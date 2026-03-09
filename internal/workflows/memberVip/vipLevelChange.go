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
	"github.com/shopspring/decimal"
	"github.com/zeromicro/go-zero/core/logx"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
)

type VipLevelChangeParam struct {
	Timezone  string
	CompanyId int64
}

func (l *vipLogic) StartVipLevelChangeWorkflow(timezone string) error {
	id := fmt.Sprintf("%s-%s", VipLevelChangeWorkflowQueue, timezone)
	options := client.ScheduleOptions{
		ID: id,
		Spec: client.ScheduleSpec{
			CronExpressions: []string{l.svcCtx.Config.CronjobInterval.VipLevelChangeInterval},
			TimeZoneName:    timezone,
		},
		Action: &client.ScheduleWorkflowAction{
			TaskQueue: VipLevelChangeWorkflowQueue,
			Workflow:  l.VipLevelChange,
			Args: []interface{}{
				VipLevelChangeParam{
					Timezone:  timezone,
					CompanyId: 0,
				},
			},
			RetryPolicy:              temporal.DefaultRetryPolicy(),
			WorkflowExecutionTimeout: time.Minute * 30,
			WorkflowRunTimeout:       time.Minute * 20,
			WorkflowTaskTimeout:      time.Minute,
		},
	}
	err := l.Upsert(options, id)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("Unable to start VipLevelChangeWorkflow err(%+v)", err)
	}
	return err
}

func (l *vipLogic) VipLevelChange(ctx workflow.Context, param VipLevelChangeParam) error {
	logger := workflow.GetLogger(ctx)
	logger.Info("VipLevelChange start", "timezone", param.Timezone)
	defer logger.Info("VipLevelChange end", "timezone", param.Timezone)
	l.now = l.nowTime(param.Timezone, workflow.Now(ctx), VipLevelChangeWorkflowQueue)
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
		if (company.Company.CompanyExtra.Timezone != param.Timezone) || (param.CompanyId != 0 && company.Company.User.Id != param.CompanyId) {
			continue
		}
		if company.Company.CompanyExtra.Timezone == param.Timezone {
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
	futures := make([]workflow.ChildWorkflowFuture, len(currCmpList))
	for index, company := range currCmpList {
		vipLevelWithConfigs, ok := listVipConfigResponse.VipLevelWithConfigs[company.Company.User.Id]
		if !ok || len(vipLevelWithConfigs.VipLevelWithConfigs) == 0 {
			continue
		}
		cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
			WorkflowID: fmt.Sprintf("%s-%v-%d", "viplevelchange", l.now.UnixMilli(), company.Company.User.Id),
		})
		futures[index] = workflow.ExecuteChildWorkflow(cctx, l.SingleCompanyVipLevelChange, company.Company, vipLevelWithConfigs.VipLevelWithConfigs)
	}
	for _, f := range futures {
		if f == nil {
			continue
		}
		if err := f.Get(ctx, nil); err != nil {
			logger.Error("SingleCompanyVipLevelChange error", "error", err)
			continue
		}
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

func (l *vipLogic) SingleCompanyVipLevelChange(ctx workflow.Context, company *users.Company, vipConfig []*userGroup.VipLevelWithConfig) error {
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())
	ctx = workflow.WithChildOptions(ctx, temporal.DefaultChildWorkflowOptions())
	logger := workflow.GetLogger(ctx)
	logger.Info("processCompanyVipLevelChange", "company", company.User.Account)

	req := &userGroup.StreamVipMemberRequest{CompanyId: company.User.Id, IncludeZero: true}
	stream, err := l.svcCtx.RpcCli.MemberVipRpcClient().StreamVipMember(l.ctx, req)
	if err != nil {
		logger.Error("StreamVipMember rpc error", "request", req, "error", err)
		return err
	}
	for {
		resp, err := stream.Recv()
		if err != nil {
			if err == io.EOF {
				break
			}
			logger.Error("StreamVipMember rpc error", "request", req, "error", err)
			return err
		}
		if resp.BaseResp.Code != svcErr.Success {
			logger.Info("StreamVipMember rpc error", "response", resp.BaseResp)
			return errors.New(resp.BaseResp.Message)
		}
		for _, member := range resp.VipMembers {
			if member.VipMember.DowngradeAt == 0 {
				member.VipMember.DowngradeAt = company.User.CreateTime
			}

			baseCurrencyForRate := member.VipMember.Currency
			if baseCurrencyForRate == "" {
				logger.Error("baseCurrencyForRate is empty", "member", member)
				continue
			}

			var exchangeRate map[string]decimal.Decimal
			err := workflow.ExecuteActivity(ctx, l.GetExchangeRateActivity, company, baseCurrencyForRate).Get(ctx, &exchangeRate)
			if err != nil {
				logger.Error("GetExchangeRateActivity error", "request", company, "member", member, "error", err)
				continue
			}

			if member.VipMember.CurrentLevelId != 0 {
				// 检查保级规则（保级流水按 vip_member.currency 与 vip_level_config.currency 换算后比较）
				var levelRetentionResp LevelRetentionResp
				err = workflow.ExecuteActivity(ctx, l.LevelRetentionActivity, vipConfig, member, exchangeRate, company.User.DefaultCurrency).Get(ctx, &levelRetentionResp)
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
					member.VipMember = levelRetentionResp.VipMember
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
				levelPromotionResp := &LevelPromotionResp{}
				// err = workflow.ExecuteActivity(ctx, l.LevelPromotionActivity, nextLevel, member).Get(ctx, &levelPromotionResp)
				levelPromotionResp, err = l.LevelPromotionActivity(logger, nextLevel, member, exchangeRate, company.User.DefaultCurrency)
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
	}
	return nil
}
