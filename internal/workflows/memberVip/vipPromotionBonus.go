package memberVip

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"time"

	"go.temporal.io/api/enums/v1"

	"git.168tzi.com/cash/cronjob/internal/workflows/temporal"
	"go.temporal.io/sdk/client"

	"git.168tzi.com/cash/common/mq/mqMsg"
	"git.168tzi.com/cash/common/plugin/mq/broker"
	"git.168tzi.com/cash/common/protocol/cashFlow"
	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"github.com/pkg/errors"
	"github.com/shopspring/decimal"
	"github.com/zeromicro/go-zero/core/logx"
	"go.temporal.io/sdk/workflow"
)

func (l *vipLogic) StartVipPromotionWorkflow() error {
	options := client.ScheduleOptions{
		ID: VipPromotionBonusWorkflowQueue,
		Spec: client.ScheduleSpec{
			CronExpressions: []string{l.svcCtx.Config.CronjobInterval.VipPromotionBonusInterval},
		},
		Action: &client.ScheduleWorkflowAction{
			TaskQueue:                VipPromotionBonusWorkflowQueue,
			Workflow:                 l.VipPromotionBonus,
			RetryPolicy:              temporal.DefaultRetryPolicy(),
			WorkflowExecutionTimeout: time.Minute * 10,
			WorkflowRunTimeout:       time.Minute * 10,
			WorkflowTaskTimeout:      time.Minute,
		},
	}
	err := l.Upsert(options, VipPromotionBonusWorkflowQueue)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("Unable to start VipPromotionBonusWorkflow err(%+v)", err)
	}
	return err
}

// VipPromotionBonus workflow
func (l *vipLogic) VipPromotionBonus(ctx workflow.Context) error {
	logger := workflow.GetLogger(ctx)
	logger.Info("VipPromotionWorkflow start")

	l.now = l.nowTime("", workflow.Now(ctx), VipPromotionBonusWorkflowQueue)

	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())

	var companyList []*users.CompanyElementInfo
	err := workflow.ExecuteActivity(ctx, l.ListCompanyActivity, context.Background()).Get(ctx, &companyList)
	if err != nil || len(companyList) == 0 {
		logger.Error("GetCompanyList failed", "error", err)
		return err
	}

	companyIDs := make([]int64, len(companyList))
	for i, company := range companyList {
		companyIDs[i] = company.Company.User.Id
	}

	var bonusList map[int64][]*userGroup.VipReward
	err = workflow.ExecuteActivity(ctx, l.ListVipReward, companyIDs).Get(ctx, &bonusList)
	if err != nil || len(bonusList) == 0 {
		logger.Info("listVipReward failed", "error", err, "bonusList", len(bonusList))
		return err
	}
	// 按公司分组 并行为每家公司启动子 Workflow
	futures := make([]workflow.ChildWorkflowFuture, len(companyList))
	for i, company := range companyList {
		bonus := bonusList[company.Company.User.Id]
		if len(bonus) == 0 {
			logger.Info("listVipReward no bonusList for company", "companyId", company.Company.User.Id)
			continue
		}
		// 启动子工作流
		cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
			WorkflowID:            fmt.Sprintf("vip_promotion_bonus_workflow_%v_%d", l.now.UnixMilli(), company.Company.User.Id),
			TaskQueue:             SingleCompanyPromotionBonusWorkflowQueue,
			WorkflowIDReusePolicy: enums.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY,
		})
		futures[i] = workflow.ExecuteChildWorkflow(cctx, l.SingleCompanyPromotionBonus, company, bonus)
	}

	// 等待所有子工作流完成
	for _, f := range futures {
		if f == nil {
			continue
		}
		if err := f.Get(ctx, nil); err != nil {
			logger.Error("SingleCompanyPromotionBonus failed", "error", err)
			return err
		}
	}

	return nil
}

// SingleCompanyPromotionBonus workflow
func (l *vipLogic) SingleCompanyPromotionBonus(ctx workflow.Context, company *users.CompanyElementInfo, bonus []*userGroup.VipReward) error {
	logger := workflow.GetLogger(ctx)
	logger.Info("Single company promotion bonus workflow start", "companyId", company.Company.User.Id)
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())

	// 获取公司汇率
	var rate map[string]string
	err := workflow.ExecuteActivity(ctx, l.ListRate, company).Get(ctx, &rate)
	if err != nil {
		logger.Error("ListRate failed for company", "companyId", company.Company.User.Id, "error", err)
		return err
	}
	// 批量获取用户最近充值的币种
	userIds := make([]int64, 0, len(bonus))
	for _, b := range bonus {
		userIds = append(userIds, b.UserId)
	}
	var currencies map[int64]string
	err = workflow.ExecuteActivity(ctx, l.GetUserLastDepositCurrency, userIds, 0, 0).Get(ctx, &currencies)
	if err != nil {
		logger.Error("GetUserLastDepositCurrency failed for company", "companyId", company.Company.User.Id, "error", err)
		return err
	}
	// 派发晋级彩金
	for _, reward := range bonus {
		userCurrency := currencies[reward.UserId]
		if !slices.Contains(company.Company.User.OpenCurrency, userCurrency) { // 用户最近充值币种不在公司开放币种范围内, 需转成公司默认币种
			userCurrency = company.Company.User.DefaultCurrency
		}
		// LevelBonus 为 vip_level_config.currency；需取得 base 到该币种的汇率以便换算到 userCurrency。
		configCurrency := reward.VipLevelConfig.Currency
		if configCurrency == "" {
			configCurrency = company.Company.User.DefaultCurrency
		}
		rateConfig, ok := rate[configCurrency]
		if !ok || rateConfig == "" {
			logx.WithContext(l.ctx).Errorf("ListRate no rate for configCurrency(%v)", configCurrency)
			return errors.New(fmt.Sprintf("ListRate no rate for configCurrency(%v)", configCurrency))
		}
		rateUser, ok := rate[userCurrency]
		if !ok || rateUser == "" {
			logx.WithContext(l.ctx).Errorf("ListRate no rate for userCurrency(%v)", userCurrency)
			return errors.New(fmt.Sprintf("ListRate no rate for userCurrency(%v)", userCurrency))
		}

		var rollback bool
		err := workflow.ExecuteActivity(ctx, l.BonusDistribution, reward, userCurrency, rateUser, rateConfig, company.Company.CompanyExtra.Timezone).Get(ctx, &rollback)
		if err != nil && !rollback {
			logger.Error("bonusDistribution failed for user", "userId", reward.UserId, "error", err)
			return err
		}
		if rollback {
			err = workflow.ExecuteActivity(ctx, l.BonusRollback, reward.Id).Get(ctx, nil)
			if err != nil {
				logger.Error("BonusRollback failed for user", "userId", reward.UserId, "error", err)
				return err
			}
		}
	}
	return nil
}

// activities
// 列出晋级彩金记录
func (l *vipLogic) ListVipReward(company []int64) (map[int64][]*userGroup.VipReward, error) {
	vipRewardList, err := l.svcCtx.RpcCli.MemberVipRpcClient().ListVipReward(l.ctx, &userGroup.ListVipRewardRequest{
		CompanyId: company,
		Claimed:   new(bool),
	})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("ListVipReward failed: %v", err)
		return nil, err
	}

	if vipRewardList.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Infof("ListVipReward failed: %v", vipRewardList.BaseResp.Message)
		return nil, errors.New(vipRewardList.BaseResp.Message)
	}

	if len(vipRewardList.VipRewards) == 0 {
		logx.WithContext(l.ctx).Infof("ListVipReward no data for company(%v)", company)
		return nil, nil
	}

	// 按公司分组
	vipRewardMap := make(map[int64][]*userGroup.VipReward)
	for _, reward := range vipRewardList.VipRewards {
		if _, ok := vipRewardMap[reward.CompanyId]; !ok {
			vipRewardMap[reward.CompanyId] = make([]*userGroup.VipReward, 0)
		}
		vipRewardMap[reward.CompanyId] = append(vipRewardMap[reward.CompanyId], reward)
	}

	return vipRewardMap, nil
}

// 派发晋级彩金
// userCurrency: 派发彩金使用的币种；rateUser: 公司 base 到 userCurrency 的汇率；rateConfig: base 到 vip_level_config.currency 的汇率（LevelBonus 为该币种）。
func (l *vipLogic) BonusDistribution(reward *userGroup.VipReward, userCurrency, rateUser, rateConfig, timezone string) (rollback bool, err error) {
	logx.WithContext(l.ctx).Infof("VipPromotionBonus distributing vipReward(%v)", reward)
	if rateUser == "" {
		return false, nil
	}

	// 1. 更新晋级彩金记录状态
	updateReq := userGroup.UpdateVipRewardRequest{
		Id:      []int64{reward.Id},
		Claimed: new(bool),
	}
	*updateReq.Claimed = true
	updateResp, err := l.svcCtx.RpcCli.MemberVipRpcClient().UpdateVipReward(l.ctx, &updateReq)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("UpdateVipReward failed: %v", err)
		return false, err
	}
	if updateResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Infof("UpdateVipReward failed: %v", updateResp.BaseResp.Message)
		return false, errors.New(updateResp.BaseResp.Message)
	}
	logx.WithContext(l.ctx).Infof("VipPromotionBonus UpdateVipReward req(%v) resp(%v)", updateReq.Id, updateResp)

	// 2. 派发晋级彩金: LevelBonus is in vip_level_config.currency; convert to userCurrency using rateUser/rateConfig.
	bonus := decimal.RequireFromString(reward.VipLevelConfig.LevelBonus)             // 晋级彩金（等级配置币种）
	multiplier := decimal.NewFromInt32(int32(reward.VipLevelConfig.BonusMultiplier)) // 彩金倍数
	if rateConfig == "" {
		rateConfig = "1"
	}
	rateConfigDec := decimal.RequireFromString(rateConfig)
	if rateConfigDec.IsZero() {
		rateConfigDec = decimal.NewFromInt(1)
	}
	// amount in userCurrency = bonus (in config currency) * rateUser / rateConfig
	amount := bonus.Mul(decimal.RequireFromString(rateUser)).Div(rateConfigDec)
	// 彩金流水要求
	cashFlowRequire := amount.Mul(multiplier)

	agentsInfo, agentId, err := l.buildAgentsInfo(reward.UserId)
	if err != nil {
		return true, err
	}
	// 构建晋级彩金消息
	award := &mqMsg.MemberAward{
		UserId:            reward.UserId,
		AgentId:           agentId,
		CreatorId:         reward.CompanyId,
		CompanyId:         reward.CompanyId,
		OrderId:           reward.UniqueOrderId,
		Currency:          userCurrency,
		Amount:            amount,
		RequireAmountFlow: cashFlowRequire,
		DepositType:       int32(cashFlow.DepositType_DepositTypeMemberVipRewardOrder),
		CreateTime:        reward.CreateTime,
		AgentsInfo:        agentsInfo,
	}
	err = l.SendBonusToKafka(award)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("SendBonusToKafka failed: %v", err)
		return true, err
	}
	logx.WithContext(l.ctx).Infof("SendBonusToKafka success: %v", award)
	loc, _ := time.LoadLocation(timezone)
	l.PromotionTransactionSync(mqMsg.PromotionType_VipPromotionBonus, award.CompanyId, award.AgentId, award.UserId, award.Currency, award.OrderId, award.Amount, loc)
	return false, nil
}

func (l *vipLogic) BonusRollback(id int64) error {
	// 回滚晋级彩金记录状态
	rollbackReq := userGroup.UpdateVipRewardRequest{
		Id:      []int64{id},
		Claimed: new(bool),
	}
	rollbackResp, err := l.svcCtx.RpcCli.MemberVipRpcClient().UpdateVipReward(l.ctx, &rollbackReq)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("UpdateVipReward failed: %v", err)
		return err
	}

	if rollbackResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Infof("UpdateVipReward failed: %v", rollbackResp.BaseResp.Message)
		return errors.New(rollbackResp.BaseResp.Message)
	}
	return nil
}

// SendBonusToKafka 发送晋级彩金到kafka
func (l *vipLogic) SendBonusToKafka(award *mqMsg.MemberAward) error {
	bytes, _ := json.Marshal(award)
	return l.svcCtx.Kafka.Publish(mqMsg.TopicMemberVipReward, &broker.Message{Body: bytes})
}

func (l *vipLogic) buildAgentsInfo(userId int64) (agentsInfo []mqMsg.MemberAwardAgentInfo, agentId int64, err error) {
	// 1. 获取用户信息
	userInfo, err := l.svcCtx.RpcCli.UserRpcClient().GetUserInfoByUserId(l.ctx, &users.GetUserInfoByUserIdRequest{UserId: userId})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("GetUserInfoByUserId failed: %v", err)
		return nil, 0, err
	}

	if userInfo.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Infof("GetUserInfoByUserId failed: %v", userInfo.BaseResp.Message)
		return nil, 0, errors.New(userInfo.BaseResp.Message)
	}

	agents := userInfo.User.Agents

	// 2. 获取代理信息
	agentUsers, err := l.svcCtx.RpcCli.UserRpcClient().ListUserWithExtra(l.ctx, &users.ListUserWithExtraRequest{UserId: agents})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("ListUser failed: %v", err)
		return nil, 0, err
	}

	if agentUsers.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Infof("ListUser failed: %v", agentUsers.BaseResp.Message)
		return nil, 0, errors.New(agentUsers.BaseResp.Message)
	}

	// 3. 获取占成信息
	agentProportionals, err := l.svcCtx.RpcCli.UserRpcClient().GetAgentProportional(l.ctx, &users.GetAgentProportionalRequest{AgentIds: agents})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("GetAgentProportional failed: %v", err)
		return nil, 0, err
	}

	if agentProportionals.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Infof("GetAgentProportional failed: %v", agentProportionals.BaseResp.Message)
		return nil, 0, errors.New(agentProportionals.BaseResp.Message)
	}

	// 4. 构建代理信息
	agentsInfo = make([]mqMsg.MemberAwardAgentInfo, 0, len(agents))

	proportionMap := make(map[int64]*users.AgentProportional)
	for _, v := range agentProportionals.Proportionals {
		if v.BizType == 1 { // 活动礼金占成
			proportionMap[v.UserId] = v
		}
	}

	for _, agent := range agentUsers.UserList {
		if agent.User.UserType != int32(users.UserType_UserTypeAgent) {
			continue
		}
		proportional, ok := proportionMap[agent.User.Id]
		if !ok {
			proportional = &users.AgentProportional{}
		}
		agentsInfo = append(agentsInfo, mqMsg.MemberAwardAgentInfo{
			AgentId:       agent.User.Id,
			AgentLevel:    agent.User.AgentLevel,
			DividendMode:  agent.AgentExtra.DividendMode,
			BizType:       proportional.BizType,
			Percent:       proportional.Percent,
			MiniBetAmount: proportional.MinBetAmount,
		})
	}

	sort.Slice(agentsInfo, func(i, j int) bool {
		return agentsInfo[i].AgentLevel < agentsInfo[j].AgentLevel
	})

	return agentsInfo, userInfo.User.AgentId, nil
}
