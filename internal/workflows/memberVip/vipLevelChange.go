package memberVip

import (
	"errors"
	"fmt"
	"io"
	"time"

	"git.168tzi.com/cash/cronjob/internal/workflows/temporal"

	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/cronjob/base"
	"github.com/shopspring/decimal"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/service"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
)

func (l *vipLogic) StartVipLevelChangeWorkflow(timezone string) error {
	id := fmt.Sprintf("%s-%s", VipLevelChangeWorkflowQueue, timezone)
	options := client.ScheduleOptions{
		ID: id,
		Spec: client.ScheduleSpec{
			CronExpressions: []string{l.svcCtx.Config.CronjobInterval.VipLevelChangeInterval},
			TimeZoneName:    timezone,
		},
		Action: &client.ScheduleWorkflowAction{
			TaskQueue:                VipLevelChangeWorkflowQueue,
			Workflow:                 l.VipLevelChangeWorkflow,
			Args:                     []interface{}{timezone},
			WorkflowExecutionTimeout: time.Minute * 30,
			WorkflowTaskTimeout:      time.Minute * 2,
			RetryPolicy:              temporal.DefaultRetryPolicy(),
		},
	}
	err := l.Upsert(options, id)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("Unable to start VipLevelChangeWorkflow err(%+v)", err)
	}
	return err
}

func (l *vipLogic) VipLevelChangeWorkflow(ctx workflow.Context, timezone string) error {
	logger := workflow.GetLogger(ctx)
	logger.Info("VipLevelChangeWorkflow start", "timezone", timezone)
	defer logger.Info("VipLevelChangeWorkflow end", "timezone", timezone)
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())
	ctx = workflow.WithChildOptions(ctx, temporal.DefaultChildWorkflowOptions())
	var companyList []*users.CompanyElementInfo
	err := workflow.ExecuteActivity(ctx, l.ListCompanyActivity).Get(ctx, &companyList)
	if err != nil {
		logger.Error("GetCompanyList error", "error", err)
		return err
	}
	// 遍历公司
	currCmpList, companyIds := make([]*users.CompanyElementInfo, 0), make([]int64, 0)
	for _, company := range companyList {
		if company.Company.CompanyExtra.Timezone == timezone {
			currCmpList = append(currCmpList, company)
			companyIds = append(companyIds, company.Company.User.Id)
		}
	}
	var listVipConfigResponse *userGroup.ListVipConfigResponse
	err = workflow.ExecuteActivity(ctx, l.ListVipConfigActivity, companyIds).Get(ctx, &listVipConfigResponse)
	if err != nil {
		logger.Error("ListVipConfig error", "request", companyIds, "error", err)
		return err
	}
	for _, company := range currCmpList {
		vipLevelWithConfigs, ok := listVipConfigResponse.VipLevelWithConfigs[company.Company.User.Id]
		if !ok || len(vipLevelWithConfigs.VipLevelWithConfigs) == 0 {
			continue
		}
		vipConfig := vipLevelWithConfigs.VipLevelWithConfigs
		logger.Info("processCompanyVipLevelChange", "company", company.Company.User.Account)
		var userIds []int64
		err = workflow.ExecuteActivity(ctx, l.ListUserIdsByCompanyActivity, company.Company.User.Id).Get(ctx, &userIds)
		if err != nil {
			logger.Error("ListUserIdsByCompany error", "request", company.Company.User.Id, "error", err)
			return err
		}
		logger.Info("ListUserIdsByCompany", "company", company.Company.User.Account, "userIdsLength", len(userIds))

		var exchangeRate map[string]decimal.Decimal
		err = workflow.ExecuteActivity(ctx, l.GetExchangeRateActivity, company.Company).Get(ctx, &exchangeRate)
		if err != nil {
			logger.Error("ListManualExchangeRate error", "request", company.Company, "error", err)
			return err
		}
		logger.Info("ExchangeRate", "company", company.Company.User.Account, "exchangeRate", exchangeRate)

		var vipMemberIds map[int64]bool
		err = workflow.ExecuteChildWorkflow(ctx, l.VipMembersWorkflow, company.Company, vipConfig, exchangeRate).Get(ctx, &vipMemberIds)
		if err != nil {
			return err
		}
		// 构建非VIP会员列表
		batch := l.svcCtx.Config.CronjobInterval.BatchMemberSize
		nonVipMembers := make([]*userGroup.VipMemberWithLevelAndConfig, 0, batch)
		for _, id := range userIds {
			if !vipMemberIds[id] {
				batch--
				nonVipMembers = append(nonVipMembers, &userGroup.VipMemberWithLevelAndConfig{
					VipMember: &userGroup.VipMember{
						UserId:        id,
						CompanyId:     company.Company.User.Id,
						TotalDeposit:  "0",
						TotalCashFlow: "0",
						DowngradeAt:   company.Company.User.CreateTime,
					},
				})
			}
			if batch == 0 {
				if err = workflow.ExecuteChildWorkflow(ctx, l.NonVipMembersWorkflow, company.Company, vipConfig, nonVipMembers, exchangeRate).Get(ctx, nil); err != nil {
					logger.Error("NonVipMembersWorkflow error", "error", err)
					return err
				}
				batch = l.svcCtx.Config.CronjobInterval.BatchMemberSize
				nonVipMembers = make([]*userGroup.VipMemberWithLevelAndConfig, 0, batch)
			}
		}
		if err = workflow.ExecuteChildWorkflow(ctx, l.NonVipMembersWorkflow, company.Company, vipConfig, nonVipMembers, exchangeRate).Get(ctx, nil); err != nil {
			logger.Error("NonVipMembersWorkflow error", "error", err)
			return err
		}
	}
	return nil
}

func (l *vipLogic) VipMembersWorkflow(ctx workflow.Context, company *users.Company, vipConfig []*userGroup.VipLevelWithConfig, exchangeRate map[string]decimal.Decimal) (map[int64]bool, error) {
	logger := workflow.GetLogger(ctx)
	logger.Info("VipMembersWorkflow start", "company", company.User.Account)
	defer logger.Info("VipMembersWorkflow end", "company", company.User.Account)
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())
	vipMemberIds := make(map[int64]bool)
	stream, err := l.svcCtx.RpcCli.MemberVipRpcClient().StreamVipMember(l.ctx, &userGroup.StreamVipMemberRequest{CompanyId: company.User.Id, IncludeZero: true})
	if err != nil {
		logger.Error("StreamVipMember rpc error", "request", company.User.Id, "error", err)
		return nil, err
	}
	for {
		resp, err := stream.Recv()
		if err != nil {
			if err == io.EOF {
				break
			}
			logger.Error("StreamVipMember rpc error", "request", company.User.Id, "error", err)
			return nil, err
		}
		if resp.BaseResp.Code != svcErr.Success {
			logger.Info("StreamVipMember rpc error", "response", resp.BaseResp)
			return nil, errors.New(resp.BaseResp.Message)
		}
		// downgrade_time处理
		for i, member := range resp.VipMembers {
			if member.VipMember.DowngradeAt == 0 {
				resp.VipMembers[i].VipMember.DowngradeAt = company.User.CreateTime
			}
		}
		logger.Info("Recv VipMember", "page", resp.Pagination.Page, "pageSize", resp.Pagination.PageSize)
		// 保级流水
		var bets map[int64]decimal.Decimal
		err = workflow.ExecuteActivity(ctx, l.GetUserBetAmountActivity, resp.VipMembers, exchangeRate, base.Maintain, company.CompanyExtra.Timezone).Get(ctx, &bets)
		if err != nil {
			return nil, err
		}
		// 累积充值
		var deposits map[int64]decimal.Decimal
		err = workflow.ExecuteActivity(ctx, l.GetUserDepositActivity, resp.VipMembers, exchangeRate).Get(ctx, &deposits)
		if err != nil {
			return nil, err
		}
		// 累积流水
		var calculateBets map[int64]decimal.Decimal
		err = workflow.ExecuteActivity(ctx, l.GetUserBetAmountActivity, resp.VipMembers, exchangeRate, base.Downgrade, company.CompanyExtra.Timezone).Get(ctx, &calculateBets)
		if err != nil {
			return nil, err
		}
		for _, member := range resp.VipMembers {
			vipMemberIds[member.VipMember.UserId] = true
			// 如果会员等级不为空，检查是否已到保级周期
			if member.VipMember.CurrentLevelId != 0 {
				retent, err := l.LevelRetention(ctx, vipConfig, member, bets[member.VipMember.UserId])
				if err != nil || !retent {
					continue
				}
			}
			for i := int(member.CurrentLevel.Level); i < len(vipConfig); i++ {
				nextLevel := vipConfig[i]
				promoted, err := l.LevelPromotion(ctx, nextLevel, member, deposits[member.VipMember.UserId], calculateBets[member.VipMember.UserId])
				if err != nil || !promoted {
					break
				}
			}
		}
	}
	return vipMemberIds, nil
}

// 处理非VIP会员
func (l *vipLogic) NonVipMembersWorkflow(ctx workflow.Context, company *users.Company, vipConfig []*userGroup.VipLevelWithConfig, nonVipMembers []*userGroup.VipMemberWithLevelAndConfig, exchangeRate map[string]decimal.Decimal) error {
	if len(nonVipMembers) == 0 {
		return nil
	}
	logger := workflow.GetLogger(ctx)
	logger.Info("NonVipMembersWorkflow start", "company", company.User.Account)
	defer logger.Info("NonVipMembersWorkflow end", "company", company.User.Account)
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())

	logger.Info("nonVipMembers", "company", company.User.Account, "length", len(nonVipMembers))
	// 获取非VIP会员的存款和投注金额
	var deposit map[int64]decimal.Decimal
	var err error
	err = workflow.ExecuteActivity(ctx, l.GetUserDepositActivity, nonVipMembers, exchangeRate).Get(ctx, &deposit)
	if err != nil {
		return err
	}

	var bet map[int64]decimal.Decimal
	err = workflow.ExecuteActivity(ctx, l.GetUserBetAmountActivity, nonVipMembers, exchangeRate, base.Downgrade, company.CompanyExtra.Timezone).Get(ctx, &bet)
	if err != nil {
		return err
	}

	// 处理非VIP会员等级
	for _, member := range nonVipMembers {
		for i := 0; i < len(vipConfig); i++ {
			nextLevel := vipConfig[i]
			promoted, err := l.LevelPromotion(ctx, nextLevel, member, deposit[member.VipMember.UserId], bet[member.VipMember.UserId])
			if err != nil || !promoted {
				break
			}
		}
	}
	return nil
}

func (l *vipLogic) LevelRetention(ctx workflow.Context, vipConfigs []*userGroup.VipLevelWithConfig, member *userGroup.VipMemberWithLevelAndConfig, betAmount decimal.Decimal) (bool, error) {
	logger := workflow.GetLogger(ctx)
	logger.Info("LevelRetentionWorkflow start", "member", member.VipMember.UserId)
	defer logger.Info("LevelRetentionWorkflow end", "member", member.VipMember.UserId)
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())
	vipLevelConfig := member.VipLevelConfig
	startTimeStamp := member.VipMember.LevelMaintainAt
	maintainPeriod := int64(vipLevelConfig.MaintainPeriod) * 24 * 60 * 60 * 1000
	if l.svcCtx.Config.Mode == service.DevMode || l.svcCtx.Config.Mode == service.TestMode {
		maintainPeriod = int64(vipLevelConfig.MaintainPeriod) * 10 * 60 * 1000 // 测试环境下10分钟为一天
	}
	now := l.nowTime()
	// 如果保级周期已到，验证保级规则
	if (now - startTimeStamp) >= maintainPeriod {
		vipMember := member.VipMember
		vipMember.LevelMaintainAt = now
		if betAmount.Round(2).LessThan(decimal.RequireFromString(vipLevelConfig.MaintainCashFlow)) {
			logger.Info("Cronjob VipLevelChange member downgrade", "member", member)
			// 保级周期内流水不满足保级流水，降级
			vipMember.LevelUpdatedAt = now
			vipMember.DowngradeAt = now
			if member.CurrentLevel.Level == 1 {
				// 如果从vip降级为普通会员，更改MemberExtra中IsVip的值
				vipMember.CurrentLevelId = 0
				vipMember.TotalDeposit = decimal.Zero.String()
				vipMember.TotalCashFlow = decimal.Zero.String()
				err := workflow.ExecuteActivity(ctx, l.ChangeIsVipActivity, member.VipMember.UserId, false).Get(ctx, nil)
				if err != nil {
					return false, err
				}
			} else {
				vipMember.CurrentLevelId = vipConfigs[member.CurrentLevel.Level-2].VipLevel.Id
				vipMember.TotalDeposit = vipConfigs[member.CurrentLevel.Level-2].VipLevelConfig.TotalDeposit
				vipMember.TotalCashFlow = vipConfigs[member.CurrentLevel.Level-2].VipLevelConfig.CashFlowRequired
			}
			var savedVipMember *userGroup.VipMember
			err := workflow.ExecuteActivity(ctx, l.SaveVipMemberActivity, vipMember).Get(ctx, &savedVipMember)
			if err != nil {
				logger.Error("SaveVipMember error", "request", vipMember, "error", err)
				return false, err
			}
			member.VipMember = savedVipMember
			return false, nil
		}
		var savedVipMember *userGroup.VipMember
		err := workflow.ExecuteActivity(ctx, l.SaveVipMemberActivity, vipMember).Get(ctx, &savedVipMember)
		if err != nil {
			logger.Error("SaveVipMember error", "request", vipMember, "error", err)
			return false, err
		}
		member.VipMember = savedVipMember
		return true, nil
	}
	return true, nil
}

func (l *vipLogic) LevelPromotion(ctx workflow.Context, nextLevel *userGroup.VipLevelWithConfig, member *userGroup.VipMemberWithLevelAndConfig, deposit, betAmount decimal.Decimal) (bool, error) {
	logger := workflow.GetLogger(ctx)
	logger.Info("LevelPromotionWorkflow start", "member", member.VipMember.UserId)
	defer logger.Info("LevelPromotionWorkflow end", "member", member.VipMember.UserId)
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())
	nextLevelRequirement := nextLevel.VipLevelConfig

	now := l.nowTime()

	logger.Info("VipLevelChange", "member", member.VipMember.UserId, "level", nextLevel.VipLevel.Id, "deposit", deposit.String(), "betAmount", betAmount.String())

	if deposit.Add(decimal.RequireFromString(member.VipMember.TotalDeposit)).LessThan(decimal.RequireFromString(nextLevelRequirement.TotalDeposit)) {
		return false, nil
	}

	if betAmount.Add(decimal.RequireFromString(member.VipMember.TotalCashFlow)).LessThan(decimal.RequireFromString(nextLevelRequirement.CashFlowRequired)) {
		return false, nil
	}

	createVipRewardReq := &userGroup.CreateVipRewardRequest{
		VipLevelId: nextLevel.VipLevel.Id,
		VipReward: &userGroup.VipReward{
			CompanyId:      member.VipMember.CompanyId,
			UserId:         member.VipMember.UserId,
			Level:          nextLevel.VipLevel.Level,
			VipLevelConfig: nextLevelRequirement,
		},
	}
	var createVipRewardResp userGroup.CreateVipRewardResponse
	err := workflow.ExecuteActivity(ctx, l.CreateVipRewardActivity, createVipRewardReq).Get(ctx, &createVipRewardResp)
	if err != nil {
		logger.Error("CreateVipReward error", "request", createVipRewardReq, "error", err)
		return false, err
	}
	if createVipRewardResp.BaseResp.Code != svcErr.Success && createVipRewardResp.BaseResp.Code != svcErr.SvcErrorExistRecord {
		logger.Error("CreateVipReward error", "request", createVipRewardReq, "error", createVipRewardResp.BaseResp.Message)
		return false, errors.New(createVipRewardResp.BaseResp.Message)
	}
	logger.Info("Cronjob VipLevelChange CreateVipReward", "request", createVipRewardReq, "response", createVipRewardResp.BaseResp.Message)
	// 晋级
	vipMember := member.VipMember
	vipMember.LevelUpdatedAt = now
	vipMember.LevelMaintainAt = now
	vipMember.TotalDeposit = member.VipMember.TotalDeposit
	vipMember.TotalCashFlow = member.VipMember.TotalCashFlow
	if createVipRewardResp.BaseResp.Code != svcErr.SvcErrorExistRecord {
		vipMember.HighestVipType = nextLevel.VipLevel.VipType
	}
	if vipMember.CurrentLevelId == 0 {
		// 更改MemberExtra中IsVip的值
		var user *users.User
		err := workflow.ExecuteActivity(ctx, l.ChangeIsVipActivity, member.VipMember.UserId, true).Get(ctx, &user)
		if err != nil {
			return false, err
		}
		// 如果是从普通会员升级到Vip，需要新建VipMember记录
		vipMember.CompanyId = member.VipMember.CompanyId
		vipMember.UserId = user.Id
		vipMember.AgentId = user.AgentId
		vipMember.AccountName = user.Account
	}
	vipMember.CurrentLevelId = nextLevel.VipLevel.Id
	var savedVipMember *userGroup.VipMember
	err = workflow.ExecuteActivity(ctx, l.SaveVipMemberActivity, vipMember).Get(ctx, &savedVipMember)
	if err != nil {
		logger.Error("SaveVipMember error", "request", vipMember, "error", err)
		return false, err
	}
	member.VipMember = savedVipMember
	return true, nil
}

func (l *vipLogic) getMaintainEndTime(levelMaintainAt int64, maintainPeriod int64, timezone string) int64 {
	maintainTime := maintainPeriod * 24 * 60 * 60 * 1000
	if l.svcCtx.Config.Mode == service.DevMode || l.svcCtx.Config.Mode == service.TestMode {
		maintainTime = maintainPeriod * 10 * 60 * 1000
	}
	maintainTime += levelMaintainAt
	loc, err := time.LoadLocation(timezone)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("LoadLocation err req(%v) err(%v)", timezone, err)
		loc = time.UTC
	}
	maintainDate := time.Unix(0, maintainTime*int64(time.Millisecond)).In(loc)
	if maintainDate.Nanosecond() == 0 {
		return maintainTime
	}
	if l.svcCtx.Config.Mode != service.DevMode && l.svcCtx.Config.Mode != service.TestMode {
		// 生产环境下，调整到下一个整天的边界
		nextDay := time.Date(maintainDate.Year(), maintainDate.Month(), maintainDate.Day()+1, 0, 0, 0, 0, loc)
		return nextDay.UnixMilli()
	}
	// 开发环境下，调整到下一个10分钟边界
	// 计算下一个整10分钟的分钟数
	nextMinuteBoundary := ((maintainDate.Minute() / 10) + 1) * 10
	// 构造下一个10分钟边界的时间
	nextTenMinutes := time.Date(maintainDate.Year(), maintainDate.Month(), maintainDate.Day(),
		maintainDate.Hour(), nextMinuteBoundary, 0, 0, loc)

	// 如果下一个10分钟时间点跨小时了
	if nextTenMinutes.Minute() == 0 {
		nextTenMinutes = time.Date(maintainDate.Year(), maintainDate.Month(), maintainDate.Day(),
			maintainDate.Hour()+1, 0, 0, 0, loc)
	}

	return nextTenMinutes.UnixMilli()
}
