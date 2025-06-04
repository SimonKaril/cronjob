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
	logx.WithContext(l.ctx).Infof("VipLevelChangeWorkflow start for timezone(%s)", timezone)
	defer logx.WithContext(l.ctx).Infof("VipLevelChangeWorkflow end for timezone(%s)", timezone)
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())
	ctx = workflow.WithChildOptions(ctx, temporal.DefaultChildWorkflowOptions())
	var companyList []*users.CompanyElementInfo
	err := workflow.ExecuteActivity(ctx, l.ListCompanyActivity).Get(ctx, &companyList)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("GetCompanyList err(%v)", err)
		return err
	}
	// 遍历公司
	for _, company := range companyList {
		if company.Company.CompanyExtra.Timezone == timezone {
			logx.WithContext(l.ctx).Infof("processCompanyVipLevelChange for company(%s)", company.Company.User.Account)
			var vipConfig *userGroup.ListVipConfigResponse
			err := workflow.ExecuteActivity(ctx, l.ListVipConfigActivity, company.Company.User.Id).Get(ctx, &vipConfig)
			if err != nil {
				logx.WithContext(l.ctx).Errorf("ListVipConfig err req(%v) err(%v): %v", company.Company.User.Id, err)
				return err
			}
			if vipConfig == nil {
				continue
			}

			var userIds []int64
			err = workflow.ExecuteActivity(ctx, l.ListUserIdsByCompanyActivity, company.Company.User.Id).Get(ctx, &userIds)
			if err != nil {
				logx.WithContext(l.ctx).Errorf("ListUserIdsByCompany err req(%v) err(%v)", company.Company.User.Id, err)
				return err
			}
			logx.WithContext(l.ctx).Infof("ListUserIdsByCompany for company(%s) ListUserIdsResp UserIds Length(%v)", company.Company.User.Account, len(userIds))

			var exchangeRate map[string]decimal.Decimal
			err = workflow.ExecuteActivity(ctx, l.GetExchangeRateActivity, company.Company).Get(ctx, &exchangeRate)
			if err != nil {
				logx.WithContext(l.ctx).Errorf("ListManualExchangeRate err req(%v) err(%v)", company.Company, err)
				return err
			}
			logx.WithContext(l.ctx).Infof("ExchangeRate for company(%s) exchangeRate(%v)", company.Company.User.Account, exchangeRate)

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
						logx.WithContext(l.ctx).Errorf("NonVipMembersWorkflow err(%v)", err)
						return err
					}
					batch = l.svcCtx.Config.CronjobInterval.BatchMemberSize
					nonVipMembers = make([]*userGroup.VipMemberWithLevelAndConfig, 0, batch)
				}
			}
			if err = workflow.ExecuteChildWorkflow(ctx, l.NonVipMembersWorkflow, company.Company, vipConfig, nonVipMembers, exchangeRate).Get(ctx, nil); err != nil {
				logx.WithContext(l.ctx).Errorf("NonVipMembersWorkflow err(%v)", err)
				return err
			}
		}
	}
	return nil
}

func (l *vipLogic) VipMembersWorkflow(ctx workflow.Context, company *users.Company, vipConfig *userGroup.ListVipConfigResponse, exchangeRate map[string]decimal.Decimal) (map[int64]bool, error) {
	logx.WithContext(l.ctx).Infof("VipMembersWorkflow start for company(%s)", company.User.Account)
	defer logx.WithContext(l.ctx).Infof("VipMembersWorkflow end for company(%s)", company.User.Account)
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())
	vipMemberIds := make(map[int64]bool)
	stream, err := l.svcCtx.RpcCli.MemberVipRpcClient().StreamVipMember(l.ctx, &userGroup.StreamVipMemberRequest{CompanyId: company.User.Id, IncludeZero: true})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("StreamVipMember rpc err req(%v) err(%v)", &company.User.Id, err)
		return nil, err
	}
	for {
		resp, err := stream.Recv()
		if err != nil {
			if err == io.EOF {
				break
			}
			logx.WithContext(l.ctx).Errorf("StreamVipMember rpc err req(%v) err(%v)", &company.User.Id, err)
			return nil, err
		}
		if resp.BaseResp.Code != svcErr.Success {
			logx.WithContext(l.ctx).Infof("StreamVipMember rpc err resp(%v)", resp.BaseResp)
			return nil, errors.New(resp.BaseResp.Message)
		}
		// downgrade_time处理
		for i, member := range resp.VipMembers {
			if member.VipMember.DowngradeAt == 0 {
				resp.VipMembers[i].VipMember.DowngradeAt = company.User.CreateTime
			}
		}
		logx.WithContext(l.ctx).Infof("Recv VipMember with page(%d) and pageSize(%d)", resp.Pagination.Page, resp.Pagination.PageSize)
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
				retent, err := l.LevelRetention(ctx, vipConfig.VipLevelWithConfigs, member, bets[member.VipMember.UserId])
				if err != nil || !retent {
					continue
				}
			}
			for i := int(member.CurrentLevel.Level); i < len(vipConfig.VipLevelWithConfigs); i++ {
				nextLevel := vipConfig.VipLevelWithConfigs[i]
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
func (l *vipLogic) NonVipMembersWorkflow(ctx workflow.Context, company *users.Company, vipConfig *userGroup.ListVipConfigResponse, nonVipMembers []*userGroup.VipMemberWithLevelAndConfig, exchangeRate map[string]decimal.Decimal) error {
	if len(nonVipMembers) == 0 {
		return nil
	}
	logx.WithContext(l.ctx).Infof("NonVipMembersWorkflow start for company(%s)", company.User.Account)
	defer logx.WithContext(l.ctx).Infof("NonVipMembersWorkflow end for company(%s)", company.User.Account)
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())

	logx.WithContext(l.ctx).Infof("nonVipMembers for company(%s) length(%v)", company.User.Account, len(nonVipMembers))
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
		for i := 0; i < len(vipConfig.VipLevelWithConfigs); i++ {
			nextLevel := vipConfig.VipLevelWithConfigs[i]
			promoted, err := l.LevelPromotion(ctx, nextLevel, member, deposit[member.VipMember.UserId], bet[member.VipMember.UserId])
			if err != nil || !promoted {
				break
			}
		}
	}
	return nil
}

func (l *vipLogic) LevelRetention(ctx workflow.Context, vipConfigs []*userGroup.VipLevelWithConfig, member *userGroup.VipMemberWithLevelAndConfig, betAmount decimal.Decimal) (bool, error) {
	logx.WithContext(l.ctx).Infof("LevelRetentionWorkflow start for member(%s)", member.VipMember.UserId)
	defer logx.WithContext(l.ctx).Infof("LevelRetentionWorkflow end for member(%s)", member.VipMember.UserId)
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
			logx.WithContext(l.ctx).Infof("Cronjob VipLevelChange member(%v) downgrade", member)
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
				logx.WithContext(l.ctx).Errorf("SaveVipMember err req(%v) err(%v)", vipMember, err)
				return false, err
			}
			member.VipMember = savedVipMember
			return false, nil
		}
		var savedVipMember *userGroup.VipMember
		err := workflow.ExecuteActivity(ctx, l.SaveVipMemberActivity, vipMember).Get(ctx, &savedVipMember)
		if err != nil {
			logx.WithContext(l.ctx).Errorf("SaveVipMember err req(%v) err(%v)", vipMember, err)
			return false, err
		}
		member.VipMember = savedVipMember
		return true, nil
	}
	return true, nil
}

func (l *vipLogic) LevelPromotion(ctx workflow.Context, nextLevel *userGroup.VipLevelWithConfig, member *userGroup.VipMemberWithLevelAndConfig, deposit, betAmount decimal.Decimal) (bool, error) {
	logx.WithContext(l.ctx).Infof("LevelPromotionWorkflow start for member(%s)", member.VipMember.UserId)
	defer logx.WithContext(l.ctx).Infof("LevelPromotionWorkflow end for member(%s)", member.VipMember.UserId)
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())
	nextLevelRequirement := nextLevel.VipLevelConfig

	now := l.nowTime

	logx.WithContext(l.ctx).Infof("VipLevelChange for member(%d) to level(%d) with deposit(%s) betAmount(%s)",
		member.VipMember.UserId, nextLevel.VipLevel.Id, deposit.String(), betAmount.String())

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
		logx.WithContext(l.ctx).Errorf("CreateVipReward err req(%v) err(%v)", &createVipRewardReq, err)
		return false, err
	}
	if createVipRewardResp.BaseResp.Code != svcErr.Success && createVipRewardResp.BaseResp.Code != svcErr.SvcErrorExistRecord {
		logx.WithContext(l.ctx).Errorf("CreateVipReward err req(%v) err(%v)", &createVipRewardReq, createVipRewardResp.BaseResp.Message)
		return false, errors.New(createVipRewardResp.BaseResp.Message)
	}
	logx.WithContext(l.ctx).Infof("Cronjob VipLevelChange CreateVipReward req(%v) resp(%s)", createVipRewardReq, createVipRewardResp.BaseResp.Message)
	// 晋级
	vipMember := member.VipMember
	vipMember.LevelUpdatedAt = now()
	vipMember.LevelMaintainAt = now()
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
		logx.WithContext(l.ctx).Errorf("SaveVipMember err req(%v) err(%v)", vipMember, err)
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
