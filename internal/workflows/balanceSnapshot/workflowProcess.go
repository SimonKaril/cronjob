package balanceSnapshot

import (
	"context"
	"fmt"
	"git.168tzi.com/cash/common/protocol/finance"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"github.com/jinzhu/now"
	"github.com/pkg/errors"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/service"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"time"
)

const (
	BalanceSnapshotWorkflowQueue = "balance-snapshot-workflows-queue"
)

func (l *SnapshotBalanceLogic) ListAllCompanyElementInfoActivity(ctx context.Context) ([]*users.CompanyElementInfo, error) {
	// 1. 获取全平台公司列表
	resCompanyList, err := l.svcCtx.RpcCli.UserRpcClient().GetCompanyList(l.ctx, &users.GetCompanyListRequest{})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("ListAllCompanyElementInfoActivity failed: %v", err)
		return nil, errors.New(svcErr.ErrorRpcServiceTxt)
	}
	if resCompanyList.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("ListAllCompanyElementInfoActivity MsgCode error, Msg: %v", resCompanyList.BaseResp.Message)
		return nil, errors.New(resCompanyList.BaseResp.Message)
	}

	logx.WithContext(l.ctx).Infof("ListAllCompanyElementInfoActivity len: %d", len(resCompanyList.ElementList))
	return resCompanyList.ElementList, nil
}

func (l *SnapshotBalanceLogic) ListMemberIdsByCompanyIdActivity(ctx context.Context, companyId int64) ([]int64, error) {
	if companyId <= 0 {
		logx.WithContext(l.ctx).Errorf("ListMemberIdsByCompanyIdActivity Check Param Error")
		return nil, errors.New(svcErr.ErrorParamTxt)
	}
	resMemberInfo, err := l.svcCtx.RpcCli.UserRpcClient().ListUserIdsByCompany(l.ctx, &users.ListUserIdsByCompanyRequest{CompanyId: []int64{companyId}})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("ListMemberIdsByCompanyIdActivity: companyId(%+v), err(%+v)", companyId, err)
		return nil, errors.New(svcErr.ErrorRpcServiceTxt)
	}

	logx.WithContext(l.ctx).Infof("ListMemberIdsByCompanyIdActivity: companyId(%+v), users len(%+v)", companyId, len(resMemberInfo.UserIds))
	return resMemberInfo.UserIds, nil
}

func (l *SnapshotBalanceLogic) SnapshotUserWalletsActivity(ctx context.Context, userId, timestamp int64) error {
	// 快照用户钱包
	rest, err := l.svcCtx.RpcCli.FinanceRpcClient().SnapshotUserLastWallet(l.ctx, &finance.SnapshotUserLastWalletRequest{
		UserId:        userId,
		LastTimestamp: timestamp,
	})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("SnapshotUserLastWallet failed: %v", err)
		return errors.New(svcErr.ErrorRpcServiceTxt)
	}
	if rest.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("SnapshotUserWallets MsgCode error, Msg: %v", rest.BaseResp.Message)
		return errors.New(rest.BaseResp.Message)
	}

	logx.WithContext(l.ctx).Infof("SnapshotUserWalletsActivity ok, userId:%v  timestamp: %d", userId, timestamp)
	return nil
}

func (l *SnapshotBalanceLogic) RetryPolicy() *temporal.RetryPolicy {
	return &temporal.RetryPolicy{
		InitialInterval:        time.Minute,
		BackoffCoefficient:     2.0,
		MaximumInterval:        600 * time.Second,
		MaximumAttempts:        3,
		NonRetryableErrorTypes: []string{},
	}
}

func (l *SnapshotBalanceLogic) ActivityOptions() workflow.ActivityOptions {
	return workflow.ActivityOptions{
		ScheduleToCloseTimeout: 40 * time.Minute,
		StartToCloseTimeout:    20 * time.Minute,
		RetryPolicy:            l.RetryPolicy(),
	}
}

type ActivityTask struct {
	f        workflow.Future
	memberId int64
}

func (l *SnapshotBalanceLogic) SnapshotUserWalletsWorkflowForCompany(ctx workflow.Context, companyInfo *users.CompanyElementInfo) error {
	var memberIds []int64
	logger := workflow.GetLogger(ctx)
	ctx = workflow.WithActivityOptions(ctx, l.ActivityOptions())
	err := workflow.ExecuteActivity(ctx, l.ListMemberIdsByCompanyIdActivity, companyInfo.Company.User.CompanyId).Get(ctx, &memberIds)
	if err != nil {
		logger.Error("ExecuteActivity ListMemberIdsByCompanyIdActivity companyId(%+v) error(%+v)", companyInfo.Company.User.CompanyId, err)
		return err
	}
	//计算公司时区的前一天的结束时间
	companyZone, _ := time.LoadLocation(companyInfo.Company.CompanyExtra.Timezone)
	nowCompanyZone := now.New(time.Now().AddDate(0, 0, -1).In(companyZone))
	endOfDay := nowCompanyZone.EndOfDay().UnixMilli()

	logger.Info("Before SnapshotUserWalletsWorkflowForCompany length memberIds is %+v, endOfDay:%d format:%s", len(memberIds), endOfDay, nowCompanyZone.EndOfDay().Format(time.DateOnly))

	if len(memberIds) > 0 {
		var tasks []ActivityTask
		for _, memberId := range memberIds {
			ctx = workflow.WithActivityOptions(ctx, l.ActivityOptions())
			logx.WithContext(l.ctx).Infof("ready for SnapshotUserWalletsActivity memberId(%+v)", memberId)
			future := workflow.ExecuteActivity(ctx, l.SnapshotUserWalletsActivity, memberId, endOfDay)
			tasks = append(tasks, ActivityTask{f: future, memberId: memberId})
		}

		// 等待child workflow任务执行结束
		for _, task := range tasks {
			if task.f == nil {
				continue
			}
			if err = task.f.Get(ctx, nil); err != nil {
				logger.Error("SnapshotUserWalletsActivity,memberId:%d failed: %v", task.memberId, err)
				return err
			}
		}
	}

	logger.Info("After All SnapshotUserWalletsWorkflowForCompany companyId:%d exec ok", companyInfo.Company.User.CompanyId)
	return nil
}

func (l *SnapshotBalanceLogic) SnapshotBalanceWorkflow(ctx workflow.Context, mode string, companyTimeZoneHourClock int) error {
	var companyInfoList []*users.CompanyElementInfo
	ctx = workflow.WithActivityOptions(ctx, l.ActivityOptions())
	logger := workflow.GetLogger(ctx)

	err := workflow.ExecuteActivity(ctx, l.ListAllCompanyElementInfoActivity).Get(ctx, &companyInfoList)
	if err != nil {
		logger.Error("ExecuteActivity ListAllCompanyElementInfoActivity error(%+v)", err)
		return err
	}

	var futures []workflow.ChildWorkflowFuture
	for _, companyInfo := range companyInfoList {
		ctx = workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
			WorkflowID: fmt.Sprintf("balance_snapshot_child_workflow_companyId_%v", companyInfo.Company.User.CompanyId),
			TaskQueue:  BalanceSnapshotWorkflowQueue,
		})
		if mode != service.ProMode {
			logger.Info("SnapshotBalanceWorkflow systemTime(%+v) companyId:%d", time.Now(), companyInfo.Company.User.CompanyId)
			// 非生产环境
			future := workflow.ExecuteChildWorkflow(ctx, l.SnapshotUserWalletsWorkflowForCompany, companyInfo)
			futures = append(futures, future)
		} else {
			companyZone, _ := time.LoadLocation(companyInfo.Company.CompanyExtra.Timezone)
			hours, _, _ := time.Now().In(companyZone).Clock()
			if hours == companyTimeZoneHourClock {
				logger.Info("SnapshotBalanceWorkflow systemTime(%+v) companyZone(%+v) companyHours(%+v) companyId:%d", time.Now(), companyZone, hours, companyInfo.Company.User.CompanyId)
				// 为该公司所设置时区的时钟点，配置默认0点，需要执行该公司的余额快照操作
				future := workflow.ExecuteChildWorkflow(ctx, l.SnapshotUserWalletsWorkflowForCompany, companyInfo)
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
			logger.Error("ResetBalanceWorkflow failed: %v", err)
			return err
		}
	}
	return nil
}

func (l *SnapshotBalanceLogic) StartSnapshotBalanceTask(ctx *svc.ServiceContext) error {
	var checkInterval string
	if ctx.Config.Mode != service.ProMode {
		checkInterval = ctx.Config.CronjobInterval.BalanceSnapshotCheckIntervalForTesting
	} else {
		checkInterval = ctx.Config.CronjobInterval.BalanceSnapshotCheckInterval
	}

	options := client.StartWorkflowOptions{
		ID:           fmt.Sprintf("balance_snapshot_parent_workflow_mode_%v", ctx.Config.Mode),
		TaskQueue:    BalanceSnapshotWorkflowQueue,
		CronSchedule: checkInterval,
	}
	_, err := l.svcCtx.TemporalCli.ExecuteWorkflow(l.ctx, options, l.SnapshotBalanceWorkflow, ctx.Config.Mode, ctx.Config.CronjobInterval.BalanceSnapshotCompanyTimeZoneHourClock)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("Unable to start ResetBalanceWorkflow err(%+v)", err)
	}

	return err
}
