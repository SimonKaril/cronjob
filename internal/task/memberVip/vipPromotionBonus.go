package memberVip

import (
	"encoding/json"
	"git.168tzi.com/cash/common/mq/mqMsg"
	"git.168tzi.com/cash/common/plugin/mq/broker"
	"git.168tzi.com/cash/common/protocol/cashFlow"
	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"github.com/pkg/errors"
	"github.com/shopspring/decimal"
	"github.com/zeromicro/go-zero/core/logx"
	"slices"
	"sort"
)

func (l *vipLogic) VipPromotionBonus() {

	// 1. 获取全平台公司列表
	companies, err := l.svcCtx.RpcCli.UserRpcClient().GetCompanyList(l.ctx, &users.GetCompanyListRequest{})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("GetCompanyList failed: %v", err)
		return
	}

	if companies.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Infof("GetCompanyList failed: %v", companies.BaseResp.Message)
		return
	}

	// 2. 按公司分批获取未派发的晋级彩金记录
	for _, company := range companies.ElementList {
		logx.WithContext(l.ctx).Infof("VipPromotionBonus for company(%v)", company.Company)
		bonusList, err := l.listVipReward(company.Company)
		if err != nil || len(bonusList) == 0 {
			continue
		}

		// 3. 获取公司汇率
		rates, err := l.listRate(company)
		if err != nil {
			continue
		}

		// 4. 批量获取用户最近充值的币种
		userIds := make([]int64, 0, len(bonusList))
		for _, b := range bonusList {
			userIds = append(userIds, b.UserId)
		}
		currencies, err := l.getUserLastDepositCurrency(userIds)
		if err != nil {
			continue
		}
		// 5. 派发晋级彩金
		for _, reward := range bonusList {
			userCurrency := currencies[reward.UserId]
			if !slices.Contains(company.Company.User.OpenCurrency, userCurrency) { // 用户最近充值币种不在公司开放币种范围内, 需转成公司默认币种
				userCurrency = company.Company.User.DefaultCurrency
			}
			l.bonusDistribution(reward, userCurrency, rates[userCurrency])
		}
	}
}

// 列出晋级彩金记录
func (l *vipLogic) listVipReward(company *users.Company) ([]*userGroup.VipReward, error) {
	vipRewardList, err := l.svcCtx.RpcCli.MemberVipRpcClient().ListVipReward(l.ctx, &userGroup.ListVipRewardRequest{
		CompanyId: []int64{company.User.Id},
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

	return vipRewardList.VipRewards, nil
}

// 派发晋级彩金
func (l *vipLogic) bonusDistribution(reward *userGroup.VipReward, userCurrency, rate string) error {
	logx.WithContext(l.ctx).Infof("VipPromotionBonus distributing vipReward(%v)", reward)
	if rate == "" {
		return nil
	}
	rollback := true
	defer func() {
		if !rollback {
			return
		}
		// 回滚晋级彩金记录状态
		rollbackReq := userGroup.UpdateVipRewardRequest{
			Id:      []int64{reward.Id},
			Claimed: new(bool),
		}
		rollbackResp, err := l.svcCtx.RpcCli.MemberVipRpcClient().UpdateVipReward(l.ctx, &rollbackReq)
		if err != nil {
			logx.WithContext(l.ctx).Errorf("UpdateVipReward failed: %v", err)
			return
		}

		if rollbackResp.BaseResp.Code != svcErr.Success {
			logx.WithContext(l.ctx).Infof("UpdateVipReward failed: %v", rollbackResp.BaseResp.Message)
			return
		}
	}()

	// 1. 更新晋级彩金记录状态
	updateReq := userGroup.UpdateVipRewardRequest{
		Id:      []int64{reward.Id},
		Claimed: new(bool),
	}
	*updateReq.Claimed = true
	updateResp, err := l.svcCtx.RpcCli.MemberVipRpcClient().UpdateVipReward(l.ctx, &updateReq)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("UpdateVipReward failed: %v", err)
		return err
	}
	if updateResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Infof("UpdateVipReward failed: %v", updateResp.BaseResp.Message)
		return errors.New(updateResp.BaseResp.Message)
	}
	logx.WithContext(l.ctx).Infof("VipPromotionBonus UpdateVipReward req(%v) resp(%v)", updateReq.Id, updateResp)

	// 2. 派发晋级彩金
	bonus := decimal.RequireFromString(reward.VipLevelConfig.LevelBonus)             // 晋级彩金
	multiplier := decimal.NewFromInt32(int32(reward.VipLevelConfig.BonusMultiplier)) // 彩金倍数
	// 派发金额(转换为用户最近充值币种)
	amount := bonus.Mul(decimal.RequireFromString(rate))
	// 彩金流水要求
	cashFlowRequire := amount.Mul(multiplier)

	agentsInfo, agentId, err := l.buildAgentsInfo(reward.UserId)
	if err != nil {
		return err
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
		return err
	}
	logx.WithContext(l.ctx).Infof("SendBonusToKafka success: %v", award)
	rollback = false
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
