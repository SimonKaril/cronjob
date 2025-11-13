package vnCreditBalanceReset

import (
	"context"
	"fmt"
	"git.168tzi.com/cash/common/protocol/finance"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/common/trace"
	"git.168tzi.com/cash/cronjob/base"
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
	VnCreditBalanceResetWorkflowQueue = "vn-credit-balance-reset-workflows-queue"
)

type VnCreditResetBalanceLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewVnCreditBalanceResetLogic(svcCtx *svc.ServiceContext) *VnCreditResetBalanceLogic {
	return &VnCreditResetBalanceLogic{
		ctx:    trace.RecreateTraceContext(context.Background(), trace.Params{}),
		svcCtx: svcCtx,
	}
}

func (l *VnCreditResetBalanceLogic) ListVnCreditCompanyElementInfoActivity(ctx context.Context) ([]*users.CompanyElementInfo, error) {
	// 1. 获取全平台公司列表
	resCompanyList, err := l.svcCtx.RpcCli.UserRpcClient().GetCompanyList(l.ctx, &users.GetCompanyListRequest{})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("ListVnCreditCompanyElementInfoActivity failed: %v", err)
		return nil, errors.New(svcErr.ErrorRpcServiceTxt)
	}
	if resCompanyList.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("ListVnCreditCompanyElementInfoActivity MsgCode error, Msg: %v", resCompanyList.BaseResp.Message)
		return nil, errors.New(resCompanyList.BaseResp.Message)
	}

	companyIds := make([]int64, 0)
	creditCompanyList := make([]*users.CompanyElementInfo, 0)
	for _, item := range resCompanyList.ElementList {
		if item.Company.User.CompanyMode == int32(users.CompanyMode_VietnamCredit) {
			creditCompanyList = append(creditCompanyList, item)
			companyIds = append(companyIds, item.Company.User.CompanyId)
		}
	}

	logx.WithContext(l.ctx).Infof("ListVnCreditCompanyElementInfoActivity companyIds=%v", companyIds)
	return creditCompanyList, nil
}

func (l *VnCreditResetBalanceLogic) ListVnCreditCreditMemberIdsByCompanyActivity(ctx context.Context, companyId int64) ([]*users.UserCreditQuota, error) {
	if companyId <= 0 {
		logx.WithContext(l.ctx).Errorf("ListVnCreditCreditMemberIdsByCompanyActivity Check Param Error")
		return nil, errors.New(svcErr.ErrorParamTxt)
	}
	resMemberInfo, err := l.svcCtx.RpcCli.UserVnCreditRpcClient().ListVnCreditMemberCreditQuotaByCompany(l.ctx, &users.ListVnCreditMemberCreditQuotaByCompanyRequest{CompanyId: companyId})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("ListVnCreditCreditMemberIdsByCompanyActivity: companyId(%+v), err(%+v)", companyId, err)
		return nil, errors.New(svcErr.ErrorRpcServiceTxt)
	}

	logx.WithContext(l.ctx).Infof("ListVnCreditCreditMemberIdsByCompanyActivity: companyId(%+v), resMemberInfo.UserIds(%+v)", companyId, resMemberInfo.UserCreditQuota)
	return resMemberInfo.UserCreditQuota, nil
}

func (l *VnCreditResetBalanceLogic) ResetVnCreditMemberWalletBalanceActivity(ctx context.Context, memberId int64) error {
	logx.WithContext(l.ctx).Infof("ResetVnCreditMemberWalletBalanceActivity Param memberId(%+v)", memberId)
	// 遍历并执行信用余额重置
	clientFinance := l.svcCtx.RpcCli.FinanceRpcClient()
	if clientFinance == nil {
		logx.WithContext(l.ctx).Errorf("ResetVnCreditMemberWalletBalanceActivity clientFinance is nil")
		return errors.New(svcErr.ErrorParamTxt)
	}
	_, err := clientFinance.ResetWalletBalance(l.ctx, &finance.ResetWalletBalanceRequest{
		UserId:     memberId,
		Currency:   "",
		WalletType: int32(finance.WalletType_Cash),
	})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("ResetVnCreditMemberWalletBalanceActivity reset memberId(%+v) wallet balance, error(%+v)", memberId, err)
		return errors.New(svcErr.ErrorRpcServiceTxt)
	}

	logx.WithContext(l.ctx).Infof("ResetVnCreditMemberWalletBalanceActivity reset memberId(%+v) wallet balance ok", memberId)
	return nil
}

func (l *VnCreditResetBalanceLogic) VnCreditResetBalanceChildWorkflowForCompany(ctx workflow.Context, companyInfo *users.CompanyElementInfo, weekday int32) error {
	var userCreditQuota []*users.UserCreditQuota
	logger := workflow.GetLogger(ctx)
	ctx = workflow.WithActivityOptions(ctx, l.ResetVnCreditBalanceActivityOptions())
	err := workflow.ExecuteActivity(ctx, l.ListVnCreditCreditMemberIdsByCompanyActivity, companyInfo.Company.User.CompanyId).Get(ctx, &userCreditQuota)
	if err != nil {
		logger.Error("ExecuteActivity ListCreditMemberIdsByCompanyActivity companyId(%+v) error(%+v)", companyInfo.Company.User.CompanyId, err)
		return err
	}
	logger.Info("Before ResetVnCreditMemberWalletBalanceActivity length memberIds is %+v", len(userCreditQuota))

	if userCreditQuota != nil && len(userCreditQuota) > 0 {
		for _, userCredit := range userCreditQuota {
			//不在重置时间不用跑
			if !base.ContainsInt32(userCredit.ResetQuotaTime, weekday) {
				continue
			}
			ctx = workflow.WithActivityOptions(ctx, l.ResetVnCreditBalanceActivityOptions())
			logx.WithContext(l.ctx).Infof("ready for ResetVnCreditBalanceActivityOptions memberId(%+v)", userCredit.UserId)
			err = workflow.ExecuteActivity(ctx, l.ResetVnCreditMemberWalletBalanceActivity, userCredit.UserId).Get(ctx, nil)
			if err != nil {
				logger.Error("ExecuteActivity ResetVnCreditMemberWalletBalanceActivity memberId(%+v) error(%+v)", userCredit.UserId, err)
				return err
			}
		}
	}

	logger.Info("After All ResetVnCreditMemberWalletBalanceActivity exec ok")
	return nil
}

func (l *VnCreditResetBalanceLogic) VnCreditResetBalanceWorkflow(ctx workflow.Context, mode string, checkInterval string, companyTimeZoneHourClock int) error {
	var companyInfoList []*users.CompanyElementInfo
	ctx = workflow.WithActivityOptions(ctx, l.ResetVnCreditBalanceActivityOptions())
	logger := workflow.GetLogger(ctx)
	logger.Info("VnCreditResetBalanceWorkflow exec ok %v %v", mode, companyTimeZoneHourClock)
	err := workflow.ExecuteActivity(ctx, l.ListVnCreditCompanyElementInfoActivity).Get(ctx, &companyInfoList)
	if err != nil {
		logger.Error("ExecuteActivity ListVnCreditCompanyElementInfoActivity error(%+v)", err)
		return err
	}

	var futures []workflow.ChildWorkflowFuture
	for _, companyInfo := range companyInfoList {
		ctx = workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
			WorkflowID: fmt.Sprintf("vn_credit_balance_reset_child_workflow_companyId_%v", companyInfo.Company.User.CompanyId),
			TaskQueue:  VnCreditBalanceResetWorkflowQueue,
		})
		companyZone, _ := time.LoadLocation(companyInfo.Company.CompanyExtra.Timezone)
		hours, _, _ := time.Now().In(companyZone).Clock()
		now := time.Now().In(companyZone)
		// 获取星期几,用户那边存的1-7需要做对应的修改
		weekday := int32(now.Weekday())
		if weekday == 0 {
			weekday = 7
		}
		if mode == service.TestMode || mode == service.DevMode {
			// 测试环境 开发环境
			future := workflow.ExecuteChildWorkflow(ctx, l.VnCreditResetBalanceChildWorkflowForCompany, companyInfo, weekday)
			futures = append(futures, future)
		} else {
			// 满足时区的公司执行
			if hours == companyTimeZoneHourClock {
				logger.Info("VnCreditResetBalanceWorkflow systemTime(%+v) companyZone(%+v) companyHours(%+v)", time.Now(), companyZone, hours)
				future := workflow.ExecuteChildWorkflow(ctx, l.VnCreditResetBalanceChildWorkflowForCompany, companyInfo, weekday)
				futures = append(futures, future)
			}
		}
	}
	logger.Info("VnCreditResetBalanceWorkflow VnCreditResetBalanceChildWorkflowForCompany futures start")
	// 等待child workflow任务执行结束
	for _, f := range futures {
		if f == nil {
			continue
		}
		if err = f.Get(ctx, nil); err != nil {
			logger.Error("VnCreditResetBalanceWorkflow VnCreditResetBalanceChildWorkflowForCompany failed: %v", err)
			return err
		}
	}
	logger.Info("VnCreditResetBalanceWorkflow VnCreditResetBalanceChildWorkflowForCompany futures end")
	return nil
}

func (l *VnCreditResetBalanceLogic) ResetVnCreditBalanceRetryPolicy() *temporal.RetryPolicy {
	return &temporal.RetryPolicy{
		InitialInterval:        time.Minute,
		BackoffCoefficient:     2.0,
		MaximumInterval:        600 * time.Second,
		MaximumAttempts:        3,
		NonRetryableErrorTypes: []string{},
	}
}

func (l *VnCreditResetBalanceLogic) ResetVnCreditBalanceActivityOptions() workflow.ActivityOptions {
	return workflow.ActivityOptions{
		ScheduleToCloseTimeout: 10 * time.Minute,
		StartToCloseTimeout:    2 * time.Minute,
		RetryPolicy:            l.ResetVnCreditBalanceRetryPolicy(),
	}
}

func (l *VnCreditResetBalanceLogic) StartVnCreditResetBalanceTask(ctx *svc.ServiceContext) error {
	var checkInterval string
	checkInterval = ctx.Config.CronjobInterval.VnCreditBalanceResetCheckInterval
	logx.Infof("StartVnCreditResetBalanceTask checkInterval %+v", checkInterval)
	options := client.StartWorkflowOptions{
		ID:           fmt.Sprintf("vn_credit_balance_reset_parent_workflow_mode_%v", ctx.Config.Mode),
		TaskQueue:    VnCreditBalanceResetWorkflowQueue,
		CronSchedule: checkInterval,
	}
	logx.Infof("StartVnCreditResetBalanceTask options %+v", options)
	_, err := l.svcCtx.TemporalCli.ExecuteWorkflow(l.ctx, options, l.VnCreditResetBalanceWorkflow, ctx.Config.Mode, checkInterval, ctx.Config.CronjobInterval.VnCreditCompanyTimeZoneHourClock)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("Unable to start StartVnCreditResetBalanceTask err(%+v)", err)
	}

	return err
}
