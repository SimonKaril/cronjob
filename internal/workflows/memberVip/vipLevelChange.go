package memberVip

import (
	"errors"
	"io"
	"time"

	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/cronjob/base"
	"github.com/shopspring/decimal"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/service"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

func (l *vipLogic) VipLevelChangeWorkflow(ctx workflow.Context, timezone string) error {
	retryPolicy := &temporal.RetryPolicy{
		InitialInterval:        time.Second,
		BackoffCoefficient:     2.0,
		MaximumInterval:        10 * time.Minute,
		MaximumAttempts:        10,
		NonRetryableErrorTypes: []string{},
	}

	options := workflow.ActivityOptions{
		StartToCloseTimeout: time.Minute,
		RetryPolicy:         retryPolicy,
	}
	ctx = workflow.WithActivityOptions(ctx, options)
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
			err := workflow.ExecuteActivity(ctx, l.listVipConfigActivity, company.Company.User.Id).Get(ctx, vipConfig)
			if err != nil {
				logx.WithContext(l.ctx).Errorf("ListVipConfig err req(%v) err(%v): %v", company.Company.User.Id, err)
				return err
			}

			var userIds []int64
			err = workflow.ExecuteActivity(ctx, l.listUserIdsByCompanyActivity, company.Company.User.Id).Get(ctx, userIds)
			if err != nil {
				logx.WithContext(l.ctx).Errorf("ListUserIdsByCompany err req(%v) err(%v)", company.Company.User.Id, err)
				return err
			}
			logx.WithContext(l.ctx).Infof("ListUserIdsByCompany for company(%s) ListUserIdsResp UserIds Length(%v)", company.Company.User.Account, len(userIds))

			var exchangeRate map[string]decimal.Decimal
			err = workflow.ExecuteActivity(ctx, l.getExchangeRateActivity, company.Company).Get(ctx, exchangeRate)
			if err != nil {
				logx.WithContext(l.ctx).Errorf("ListManualExchangeRate err req(%v) err(%v)", company.Company, err)
				return err
			}
			logx.WithContext(l.ctx).Infof("ExchangeRate for company(%s) exchangeRate(%v)", company.Company.User.Account, exchangeRate)

			var vipMemberIds map[int64]bool
			err = workflow.ExecuteChildWorkflow(ctx, l.vipMembersWorkflow, company, vipConfig, exchangeRate).Get(ctx, vipMemberIds)
			if err != nil {
				return err
			}

			err = workflow.ExecuteChildWorkflow(ctx, l.nonVipMembersWorkflow, company, vipConfig, userIds, vipMemberIds, exchangeRate).Get(ctx, nil)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func (l *vipLogic) vipMembersWorkflow(ctx workflow.Context, company *users.Company, vipConfig *userGroup.ListVipConfigResponse, exchangeRate map[string]decimal.Decimal) (map[int64]bool, error) {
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
		err = workflow.ExecuteActivity(ctx, l.getUserBetAmountActivity, resp.VipMembers, exchangeRate, base.Maintain, company.CompanyExtra.Timezone).Get(ctx, &bets)
		if err != nil {
			return nil, err
		}
		// 累积充值
		var deposits map[int64]decimal.Decimal
		err = workflow.ExecuteActivity(ctx, l.getUserDepositActivity, resp.VipMembers, exchangeRate).Get(ctx, &deposits)
		if err != nil {
			return nil, err
		}
		// 累积流水
		var calculateBets map[int64]decimal.Decimal
		err = workflow.ExecuteActivity(ctx, l.getUserBetAmountActivity, resp.VipMembers, exchangeRate, base.Downgrade, company.CompanyExtra.Timezone).Get(ctx, &calculateBets)
		if err != nil {
			return nil, err
		}
		for _, member := range resp.VipMembers {
			vipMemberIds[member.VipMember.UserId] = true
			// 如果会员等级不为空，检查是否已到保级周期
			if member.VipMember.CurrentLevelId != 0 {
				var retent bool
				err = workflow.ExecuteActivity(ctx, l.levelRetentionActivity, vipConfig.VipLevelWithConfigs, member, bets[member.VipMember.UserId]).Get(ctx, &retent)
				if err != nil || !retent {
					continue
				}
			}
			for i := int(member.CurrentLevel.Level); i < len(vipConfig.VipLevelWithConfigs); i++ {
				nextLevel := vipConfig.VipLevelWithConfigs[i]
				var promoted bool
				err = workflow.ExecuteActivity(ctx, l.levelPromotionActivity, nextLevel, member, deposits[member.VipMember.UserId], calculateBets[member.VipMember.UserId]).Get(ctx, &promoted)
				if err != nil || !promoted {
					break
				}
			}
		}
	}
	return vipMemberIds, nil
}

// 处理非VIP会员
func (l *vipLogic) nonVipMembersWorkflow(ctx workflow.Context, company *users.Company, vipConfig *userGroup.ListVipConfigResponse,
	userIds []int64, vipMemberIds map[int64]bool, exchangeRate map[string]decimal.Decimal) error {

	nonVipMembers := make([]*userGroup.VipMemberWithLevelAndConfig, 0, len(userIds))

	// 构建非VIP会员列表
	for _, id := range userIds {
		if !vipMemberIds[id] {
			nonVipMembers = append(nonVipMembers, &userGroup.VipMemberWithLevelAndConfig{
				VipMember: &userGroup.VipMember{
					UserId:        id,
					CompanyId:     company.User.Id,
					TotalDeposit:  "0",
					TotalCashFlow: "0",
					DowngradeAt:   company.User.CreateTime,
				},
			})
		}
	}

	if len(nonVipMembers) == 0 {
		return nil
	}

	logx.WithContext(l.ctx).Infof("processNonVipMembers for company(%s) nonVipMembers Length(%d)", company.User.Account, len(nonVipMembers))

	// 获取非VIP会员的存款和投注金额
	var deposit map[int64]decimal.Decimal
	var err error
	err = workflow.ExecuteActivity(ctx, l.getUserDepositActivity, nonVipMembers, exchangeRate).Get(ctx, &deposit)
	if err != nil {
		return err
	}

	var bet map[int64]decimal.Decimal
	err = workflow.ExecuteActivity(ctx, l.getUserBetAmountActivity, nonVipMembers, exchangeRate, base.Downgrade, company.CompanyExtra.Timezone).Get(ctx, &bet)
	if err != nil {
		return err
	}

	// 处理非VIP会员等级
	for _, member := range nonVipMembers {
		for i := 0; i < len(vipConfig.VipLevelWithConfigs); i++ {
			nextLevel := vipConfig.VipLevelWithConfigs[i]
			var promoted bool
			err = workflow.ExecuteActivity(ctx, l.levelPromotionActivity, nextLevel, member,
				deposit[member.VipMember.UserId], bet[member.VipMember.UserId]).Get(ctx, &promoted)
			if err != nil || !promoted {
				break
			}
		}
	}
	return nil
}

func (l *vipLogic) changeIsVip(userId int64, isVip bool) (*users.User, error) {
	m, err := l.svcCtx.RpcCli.UserRpcClient().GetUserInfoByUserId(l.ctx, &users.GetUserInfoByUserIdRequest{UserId: userId})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("GetUserInfoByUserId err req(%v) err(%v)", userId, err)
		return nil, err
	}

	if m.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("GetUserInfoByUserId err req(%v) err(%v)", userId, err)
		return nil, errors.New(m.BaseResp.Message)
	}

	putMemberBasicInfoReq := &users.PutMemberBasicInfoRequest{
		UserId:   m.User.Id,
		Gender:   m.User.Gender,
		Birthday: m.User.Birthday,
		NickName: m.User.NickName,
		IsVip:    &isVip,
	}
	putMemberBasicInfoResp, err := l.svcCtx.RpcCli.UserRpcClient().PutMemberBasicInfo(l.ctx, putMemberBasicInfoReq)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("PutMemberBasicInfo err req(%v) err(%v)", putMemberBasicInfoReq, err)
		return nil, err
	}
	if putMemberBasicInfoResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("PutMemberBasicInfo err req(%v) err(%v)", putMemberBasicInfoReq, putMemberBasicInfoResp.Message)
		return nil, errors.New(putMemberBasicInfoResp.Message)
	}
	return m.User, nil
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
