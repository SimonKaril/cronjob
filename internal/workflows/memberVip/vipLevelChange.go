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
			WorkflowExecutionTimeout: time.Minute * 60,
			WorkflowTaskTimeout:      time.Minute * 5,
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
	l.now = l.nowTime(timezone, workflow.Now(ctx))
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
	ch := workflow.NewChannel(ctx)
	for _, company := range currCmpList {
		workflow.Go(ctx, func(ctx workflow.Context) {
			defer ch.Send(ctx, nil)
			vipLevelWithConfigs, ok := listVipConfigResponse.VipLevelWithConfigs[company.Company.User.Id]
			if !ok || len(vipLevelWithConfigs.VipLevelWithConfigs) == 0 {
				return
			}
			vipConfig := vipLevelWithConfigs.VipLevelWithConfigs
			logger.Info("processCompanyVipLevelChange", "company", company.Company.User.Account)
			var userIds []int64
			err = workflow.ExecuteActivity(ctx, l.ListUserIdsByCompanyActivity, company.Company.User.Id).Get(ctx, &userIds)
			if err != nil {
				logger.Error("ListUserIdsByCompany error", "request", company.Company.User.Id, "error", err)
				return
			}
			logger.Info("ListUserIdsByCompany", "company", company.Company.User.Account, "userIdsLength", len(userIds))

			var exchangeRate map[string]decimal.Decimal
			err = workflow.ExecuteActivity(ctx, l.GetExchangeRateActivity, company.Company).Get(ctx, &exchangeRate)
			if err != nil {
				logger.Error("ListManualExchangeRate error", "request", company.Company, "error", err)
				return
			}
			logger.Info("ExchangeRate", "company", company.Company.User.Account, "exchangeRate", exchangeRate)

			var vipMemberIds map[int64]bool
			err = workflow.ExecuteChildWorkflow(ctx, l.VipMembersWorkflow, company.Company, vipConfig, exchangeRate).Get(ctx, &vipMemberIds)
			if err != nil {
				return
			}
			// 构建非VIP会员列表
			batch := l.svcCtx.Config.CronjobInterval.BatchMemberSize
			nonVipMembers := make([]*userGroup.VipMemberWithLevelAndConfig, 0, batch)
			futures := make([]workflow.ChildWorkflowFuture, len(userIds)/batch+1)
			index := 0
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
					futures[index] = workflow.ExecuteChildWorkflow(ctx, l.NonVipMembersWorkflow, company.Company, vipConfig, nonVipMembers, exchangeRate)
					index++
					batch = l.svcCtx.Config.CronjobInterval.BatchMemberSize
					nonVipMembers = make([]*userGroup.VipMemberWithLevelAndConfig, 0, batch)
				}
			}
			futures[index] = workflow.ExecuteChildWorkflow(ctx, l.NonVipMembersWorkflow, company.Company, vipConfig, nonVipMembers, exchangeRate)
			// 等待所有子 Workflow 完成
			for _, f := range futures {
				if f == nil {
					continue
				}
				if err := f.Get(ctx, nil); err != nil {
					logger.Error("NonVipMembersWorkflow error", "error", err)
					return
				}
			}
		})
	}
	for range currCmpList {
		ch.Receive(ctx, nil)
	}
	return nil
}

type LevelRetentionResp struct {
	Retent      bool
	ChangeIsVip bool
	VipMember   *userGroup.VipMember
}

type LevelPromotionResp struct {
	Promoted    bool
	ChangeIsVip bool
	VipMember   *userGroup.VipMember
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
				// 检查保级规则
				var levelRetentionResp LevelRetentionResp
				err = workflow.ExecuteActivity(ctx, l.LevelRetentionActivity, vipConfig, member, bets[member.VipMember.UserId]).Get(ctx, &levelRetentionResp)
				if err != nil {
					continue
				}
				// 记录更新后的数据
				if levelRetentionResp.VipMember != nil {
					var savedVipMember *userGroup.VipMember
					err = workflow.ExecuteActivity(ctx, l.SaveVipMemberActivity, levelRetentionResp.VipMember).Get(ctx, &savedVipMember)
					if err != nil {
						continue
					}
					member.VipMember = savedVipMember
				}
				// 如果用户降级为普通会员，需更改用户状态
				if levelRetentionResp.ChangeIsVip {
					err := workflow.ExecuteActivity(ctx, l.ChangeIsVipActivity, member.VipMember.UserId, false).Get(ctx, nil)
					if err != nil {
						continue
					}
				}
				// 如果用户保级失败则无需判断晋级规则直接进入下一个循环
				if !levelRetentionResp.Retent {
					continue
				}
			}
			for i := int(member.CurrentLevel.Level); i < len(vipConfig); i++ {
				nextLevel := vipConfig[i]
				// 检查晋级规则， 晋级规则不通过直接返回
				var levelPromotionResp LevelPromotionResp
				err = workflow.ExecuteActivity(ctx, l.LevelPromotionActivity, nextLevel, member, deposits[member.VipMember.UserId], calculateBets[member.VipMember.UserId]).Get(ctx, &levelPromotionResp)
				if err != nil || !levelPromotionResp.Promoted {
					break
				}
				// 晋级规则通过后创建晋级彩金记录
				var createVipRewardResp userGroup.CreateVipRewardResponse
				err = workflow.ExecuteActivity(ctx, l.CreateVipRewardActivity, nextLevel, member).Get(ctx, &createVipRewardResp)
				if err != nil {
					break
				}
				// 如果用户从普通用户晋级，需更改用户状态
				if levelPromotionResp.ChangeIsVip {
					var user *users.User
					err := workflow.ExecuteActivity(ctx, l.ChangeIsVipActivity, member.VipMember.UserId, true).Get(ctx, &user)
					if err != nil {
						break
					}
				}
				if createVipRewardResp.BaseResp.Code != svcErr.SvcErrorExistRecord {
					levelPromotionResp.VipMember.HighestVipType = nextLevel.VipLevel.VipType
				}
				var savedVipMember *userGroup.VipMember
				err = workflow.ExecuteActivity(ctx, l.SaveVipMemberActivity, levelPromotionResp.VipMember).Get(ctx, &savedVipMember)
				if err != nil {
					break
				}
				member.VipMember = savedVipMember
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
	var deposits map[int64]decimal.Decimal
	var err error
	err = workflow.ExecuteActivity(ctx, l.GetUserDepositActivity, nonVipMembers, exchangeRate).Get(ctx, &deposits)
	if err != nil {
		return err
	}

	var bets map[int64]decimal.Decimal
	err = workflow.ExecuteActivity(ctx, l.GetUserBetAmountActivity, nonVipMembers, exchangeRate, base.Downgrade, company.CompanyExtra.Timezone).Get(ctx, &bets)
	if err != nil {
		return err
	}

	// 处理非VIP会员等级
	for _, member := range nonVipMembers {
		for i := 0; i < len(vipConfig); i++ {
			nextLevel := vipConfig[i]
			// 检查晋级规则， 晋级规则不通过直接返回
			var levelPromotionResp LevelPromotionResp
			err = workflow.ExecuteActivity(ctx, l.LevelPromotionActivity, nextLevel, member, deposits[member.VipMember.UserId], bets[member.VipMember.UserId]).Get(ctx, &levelPromotionResp)
			if err != nil || !levelPromotionResp.Promoted {
				break
			}
			// 晋级规则通过后创建晋级彩金记录
			var createVipRewardResp userGroup.CreateVipRewardResponse
			err = workflow.ExecuteActivity(ctx, l.CreateVipRewardActivity, nextLevel, member).Get(ctx, &createVipRewardResp)
			if err != nil {
				break
			}
			// 如果用户从普通用户晋级，需更改用户状态
			if levelPromotionResp.ChangeIsVip {
				var user *users.User
				err := workflow.ExecuteActivity(ctx, l.ChangeIsVipActivity, member.VipMember.UserId, true).Get(ctx, &user)
				if err != nil {
					break
				}
				// 初次由非会员晋升至会员需初始化数据
				levelPromotionResp.VipMember.UserId = user.Id
				levelPromotionResp.VipMember.AgentId = user.AgentId
				levelPromotionResp.VipMember.AccountName = user.Account
			}
			if createVipRewardResp.BaseResp.Code != svcErr.SvcErrorExistRecord {
				levelPromotionResp.VipMember.HighestVipType = nextLevel.VipLevel.VipType
			}
			var savedVipMember *userGroup.VipMember
			err = workflow.ExecuteActivity(ctx, l.SaveVipMemberActivity, levelPromotionResp.VipMember).Get(ctx, &savedVipMember)
			if err != nil {
				break
			}
			member.VipMember = savedVipMember
		}
	}
	return nil
}

func (l *vipLogic) getMaintainEndTime(levelMaintainAt int64, maintainPeriod int64, timezone string) int64 {
	maintainTime := maintainPeriod * 24 * 60 * 60 * 1000
	if l.svcCtx.Config.Mode == service.DevMode || l.svcCtx.Config.Mode == service.TestMode {
		maintainTime = maintainPeriod * 20 * 60 * 1000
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
	// 开发环境下，调整到下一个20分钟边界
	// 计算下一个整10分钟的分钟数
	nextMinuteBoundary := ((maintainDate.Minute() / 20) + 1) * 20
	// 构造下一个20分钟边界的时间
	nextTenMinutes := time.Date(maintainDate.Year(), maintainDate.Month(), maintainDate.Day(),
		maintainDate.Hour(), nextMinuteBoundary, 0, 0, loc)

	// 如果下一个20分钟时间点跨小时了
	if nextTenMinutes.Minute() == 0 {
		nextTenMinutes = time.Date(maintainDate.Year(), maintainDate.Month(), maintainDate.Day(),
			maintainDate.Hour()+1, 0, 0, 0, loc)
	}

	return nextTenMinutes.UnixMilli()
}
