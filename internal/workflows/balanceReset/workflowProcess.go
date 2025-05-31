package balanceReset

import (
	"context"
	"fmt"
	"git.168tzi.com/cash/common/protocol/finance"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"github.com/pkg/errors"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/service"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"time"
)

const (
	BalanceResetWorkflowQueue = "balance-reset-workflows-queue"
)

func (l *ResetBalanceLogic) ListCreditCompanyElementInfoActivity(ctx context.Context) ([]*users.CompanyElementInfo, error) {
	// 1. 获取全平台公司列表
	resCompanyList, err := l.svcCtx.RpcCli.UserRpcClient().GetCompanyList(l.ctx, &users.GetCompanyListRequest{})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("ListCreditCompanyElementInfoActivity failed: %v", err)
		return nil, errors.New(svcErr.ErrorRpcServiceTxt)
	}
	if resCompanyList.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("ListCreditCompanyElementInfoActivity MsgCode error, Msg: %v", resCompanyList.BaseResp.Message)
		return nil, errors.New(resCompanyList.BaseResp.Message)
	}

	companyIds := make([]int64, 0)
	creditCompanyList := make([]*users.CompanyElementInfo, 0)
	for _, item := range resCompanyList.ElementList {
		if item.Company.User.CompanyMode == int32(users.CompanyMode_Credit) {
			creditCompanyList = append(creditCompanyList, item)
			companyIds = append(companyIds, item.Company.User.CompanyId)
		}
	}

	logx.WithContext(l.ctx).Infof("ListCreditCompanyElementInfoActivity companyIds=%v", companyIds)
	return creditCompanyList, nil
}

func (l *ResetBalanceLogic) ListCreditMemberIdsByCompanyActivity(ctx context.Context, companyId int64) ([]int64, error) {
	if companyId <= 0 {
		logx.WithContext(l.ctx).Errorf("ListCreditMemberIdsByCompanyActivity Check Param Error")
		return nil, errors.New(svcErr.ErrorParamTxt)
	}
	resMemberInfo, err := l.svcCtx.RpcCli.UserRpcClient().ListCreditMemberIdsByCompany(l.ctx, &users.ListCreditMemberIdsByCompanyRequest{CompanyId: companyId})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("ListCreditMemberIdsByCompanyActivity: companyId(%+v), err(%+v)", companyId, err)
		return nil, errors.New(svcErr.ErrorRpcServiceTxt)
	}

	logx.WithContext(l.ctx).Infof("ListCreditMemberIdsByCompanyActivity: companyId(%+v), resMemberInfo.UserIds(%+v)", resMemberInfo.UserIds)
	return resMemberInfo.UserIds, nil
}

func (l *ResetBalanceLogic) ResetMemberWalletBalanceActivity(ctx context.Context, memberId int64) error {
	logx.WithContext(l.ctx).Infof("ResetMemberWalletBalanceActivity Param memberId(%+v)", memberId)
	// 遍历并执行信用余额重置
	clientFinance := l.svcCtx.RpcCli.FinanceRpcClient()
	if clientFinance == nil {
		logx.WithContext(l.ctx).Errorf("ResetMemberWalletBalanceActivity clientFinance is nil")
		return errors.New(svcErr.ErrorParamTxt)
	}
	_, err := clientFinance.ResetWalletBalance(l.ctx, &finance.ResetWalletBalanceRequest{
		UserId:     memberId,
		Currency:   "",
		WalletType: int32(finance.WalletType_Cash),
	})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("ResetMemberWalletBalanceActivity reset memberId(%+v) wallet balance, error(%+v)", memberId, err)
		return errors.New(svcErr.ErrorRpcServiceTxt)
	}

	logx.WithContext(l.ctx).Infof("ResetMemberWalletBalanceActivity reset memberId(%+v) wallet balance ok", memberId)
	return nil
}

func (l *ResetBalanceLogic) ResetBalanceChildWorkflowForCompany(ctx workflow.Context, companyInfo *users.CompanyElementInfo) error {
	var memberIds []int64
	ctx = workflow.WithActivityOptions(ctx, l.ResetBalanceActivityOptions())
	err := workflow.ExecuteActivity(ctx, l.ListCreditMemberIdsByCompanyActivity, companyInfo.Company.User.CompanyId).Get(ctx, &memberIds)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("ExecuteActivity ListCreditMemberIdsByCompanyActivity companyId(%+v) error(%+v)", companyInfo.Company.User.CompanyId, err)
		return err
	}
	logx.WithContext(l.ctx).Infof("Before ResetMemberWalletBalanceActivity length memberIds is %+v", len(memberIds))

	if len(memberIds) > 0 {
		for _, memberId := range memberIds {
			ctx = workflow.WithActivityOptions(ctx, l.ResetBalanceActivityOptions())
			logx.WithContext(l.ctx).Infof("ready for ResetMemberWalletBalanceActivity memberId(%+v)", memberId)
			err = workflow.ExecuteActivity(ctx, l.ResetMemberWalletBalanceActivity, memberId).Get(ctx, nil)
			if err != nil {
				logx.WithContext(l.ctx).Errorf("ExecuteActivity ResetMemberWalletBalanceActivity memberId(%+v) error(%+v)", memberId, err)
				return err
			}
		}
	}

	logx.WithContext(l.ctx).Infof("After All ResetMemberWalletBalanceActivity exec ok")
	return nil
}

func (l *ResetBalanceLogic) ResetBalanceWorkflow(ctx workflow.Context, mode string, checkInterval string, companyTimeZoneHourClock int) error {
	var companyInfoList []*users.CompanyElementInfo
	ctx = workflow.WithActivityOptions(ctx, l.ResetBalanceActivityOptions())

	err := workflow.ExecuteActivity(ctx, l.ListCreditCompanyElementInfoActivity).Get(ctx, &companyInfoList)
	if err != nil {
		logx.Errorf("ExecuteActivity ListCreditCompanyElementInfoActivity error(%+v)", err)
		return err
	}

	var futures []workflow.ChildWorkflowFuture
	for _, companyInfo := range companyInfoList {
		ctx = workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
			WorkflowID: fmt.Sprintf("balance_reset_child_workflow_companyId_%v", companyInfo.Company.User.CompanyId),
			TaskQueue:  BalanceResetWorkflowQueue,
		})
		if mode != service.ProMode {
			// 非生产环境
			future := workflow.ExecuteChildWorkflow(ctx, l.ResetBalanceChildWorkflowForCompany, companyInfo)
			futures = append(futures, future)
		} else {
			companyZone, _ := time.LoadLocation(companyInfo.Company.CompanyExtra.Timezone)
			hours, _, _ := time.Now().In(companyZone).Clock()
			if hours == companyTimeZoneHourClock {
				logx.Infof("ResetBalanceWorkflow sysLoalZoneTime(%+v) companyZone(%+v) companyHours(%+v)", time.Now(), companyZone, hours)
				// 为该公司所设置时区的时钟点，配置默认0点，需要执行该公司的余额重置操作
				future := workflow.ExecuteChildWorkflow(ctx, l.ResetBalanceChildWorkflowForCompany, companyInfo)
				futures = append(futures, future)
			}
		}
	}

	// 等待child workflow任务执行结束
	for _, f := range futures {
		if f == nil {
			continue
		}
		if err = f.Get(ctx, nil); err != nil {
			logx.WithContext(l.ctx).Errorf("ResetBalanceWorkflow failed: %v", err)
			return err
		}
	}
	return nil
}

func (l *ResetBalanceLogic) ResetBalanceRetryPolicy() *temporal.RetryPolicy {
	return &temporal.RetryPolicy{
		InitialInterval:        time.Minute,
		BackoffCoefficient:     2.0,
		MaximumInterval:        600 * time.Second,
		MaximumAttempts:        3,
		NonRetryableErrorTypes: []string{},
	}
}

func (l *ResetBalanceLogic) ResetBalanceActivityOptions() workflow.ActivityOptions {
	return workflow.ActivityOptions{
		ScheduleToCloseTimeout: 5 * time.Minute,
		StartToCloseTimeout:    time.Minute,
		RetryPolicy:            l.ResetBalanceRetryPolicy(),
	}
}

func (l *ResetBalanceLogic) StartResetBalanceTask(ctx *svc.ServiceContext) error {
	var checkInterval string
	if ctx.Config.Mode != service.ProMode {
		checkInterval = ctx.Config.CronjobInterval.BalanceResetCheckIntervalForTesting
	} else {
		checkInterval = ctx.Config.CronjobInterval.BalanceResetCheckInterval
	}

	options := client.StartWorkflowOptions{
		ID:           fmt.Sprintf("balance_reset_parent_workflow_mode_%v", ctx.Config.Mode),
		TaskQueue:    BalanceResetWorkflowQueue,
		CronSchedule: checkInterval,
	}
	_, err := l.svcCtx.TemporalCli.ExecuteWorkflow(l.ctx, options, l.ResetBalanceWorkflow, ctx.Config.Mode, checkInterval, ctx.Config.CronjobInterval.CompanyTimeZoneHourClock)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("Unable to start ResetBalanceWorkflow err(%+v)", err)
	}

	return err
}
