package usersRebate

import (
	"context"
	"fmt"
	"time"

	"git.168tzi.com/cash/common/protocol/cashFlow"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/common/utils"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"github.com/pkg/errors"
	"github.com/shopspring/decimal"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/service"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

const (
	UsersRebateWorkflowQueue = "users_rebate_workflow_queue"
)

func (l *UsersRebateLogic) UsersRebateActivityOptions() workflow.ActivityOptions {
	return workflow.ActivityOptions{
		ScheduleToCloseTimeout: 5 * time.Minute,
		StartToCloseTimeout:    time.Minute,
		RetryPolicy:            l.UsersRebatePolicy(),
	}
}

func (l *UsersRebateLogic) UsersRebatePolicy() *temporal.RetryPolicy {
	return &temporal.RetryPolicy{
		InitialInterval:        time.Minute,
		BackoffCoefficient:     2.0,
		MaximumInterval:        600 * time.Second,
		MaximumAttempts:        3,
		NonRetryableErrorTypes: []string{},
	}
}

func (l *UsersRebateLogic) StartUsersRebateTask(ctx *svc.ServiceContext) error {
	var checkInterval string
	var processRebateClock int
	var latestInHoursForTesting int
	if ctx.Config.Mode != service.ProMode {
		checkInterval = ctx.Config.CronjobInterval.UsersRebateCheckIntervalForTesting
		latestInHoursForTesting = ctx.Config.CronjobInterval.UsersRebateRelatedLatestInHoursForTesting
	} else {
		checkInterval = ctx.Config.CronjobInterval.UsersRebateCheckInterval
		processRebateClock = ctx.Config.CronjobInterval.UsersRebateCompanyTimeZoneHourClock
	}

	options := client.StartWorkflowOptions{
		ID:           fmt.Sprintf("users_rebate_parent_workflow_mode_%v", ctx.Config.Mode),
		TaskQueue:    UsersRebateWorkflowQueue,
		CronSchedule: checkInterval,
	}
	_, err := l.svcCtx.TemporalCli.ExecuteWorkflow(l.ctx, options, l.UsersRebateWorkflow, ctx.Config.Mode, latestInHoursForTesting, processRebateClock)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("Unable to start ResetBalanceWorkflow err(%+v)", err)
	}

	return err
}

func (l *UsersRebateLogic) UsersRebateWorkflow(ctx workflow.Context, mode string, rebateOrderTimeRangeForTesting int, processRebateClock int) error {
	var companyInfoList []*users.CompanyElementInfo
	ctx = workflow.WithActivityOptions(ctx, l.UsersRebateActivityOptions())
	wfLogger := workflow.GetLogger(ctx)

	// 获取公司列表
	err := workflow.ExecuteActivity(ctx, l.ListCompanyElementInfoActivity).Get(ctx, &companyInfoList)
	if err != nil {
		wfLogger.Error("ExecuteActivity ListCompanyElementInfoActivity error(%+v)", err)
		return err
	}

	var futures []workflow.ChildWorkflowFuture
	// 每个公司 开启一个子任务
	for _, companyInfo := range companyInfoList {
		logx.WithContext(l.ctx).Infof("UsersRebateWorkflow  每个公司开启一个子任务 curTime(%+v), companyId(%+v)", time.Now(), companyInfo.Company.User.CompanyId)

		ctx = workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
			WorkflowID: fmt.Sprintf("users_rebate_child_workflow_companyId_%v", companyInfo.Company.User.CompanyId),
			TaskQueue:  UsersRebateWorkflowQueue,
		})

		//if mode != service.ProMode {
		//	// 非生产环境dev,为了方便QA人员验证,仅处理最近UsersRebateRelatedLatestInHoursForTesting小时内的返水记录进行处理
		//	companyZone, _ := time.LoadLocation(companyInfo.Company.CompanyExtra.Timezone)
		//	now := time.Now()
		//	beforeNow := now.Add(-time.Duration(rebateOrderTimeRangeForTesting) * time.Hour)
		//
		//	// 转换为指定公司时区的实时日期与时间，然后再获取统计下注记录的起止时间
		//	curTimeInZone := time.Date(now.Year(), now.Month(), now.Day(), now.Hour(), now.Minute(), now.Second(), now.Nanosecond(), now.Location()).In(companyZone)
		//	beforeTimeInZone := time.Date(beforeNow.Year(), beforeNow.Month(), beforeNow.Day(), beforeNow.Hour(), beforeNow.Minute(), beforeNow.Second(),
		//		beforeNow.Nanosecond(), beforeNow.Location()).In(companyZone)
		//
		//	logx.WithContext(l.ctx).Infof("UsersRebateWorkflow systemTime(%+v), rebate time between BeginTime(%+v) and EndTime(%+v)", now, beforeTimeInZone.UnixMilli(), curTimeInZone.UnixMilli())
		//	future := workflow.ExecuteChildWorkflow(ctx, l.UsersRebateChildWorkflowForCompany, companyInfo.Company.User.CompanyId, beforeTimeInZone.UnixMilli(), curTimeInZone.UnixMilli())
		//	futures = append(futures, future)
		//} else {
		//	// 当前系统时区时间转换到公司所对应的时区时间
		//	companyZone, _ := time.LoadLocation(companyInfo.Company.CompanyExtra.Timezone)
		//	hours, _, _ := time.Now().In(companyZone).Clock()
		//
		//	if hours == processRebateClock {
		//		// 默认早上8点统计上一天【UnixMilli】的00：00：00到 23：59：59的返水金额
		//		yesterday := time.Now().AddDate(0, 0, -1)
		//		beginTime, endTime := base.GetStartAndEndOfDayByTimezone(l.ctx, yesterday, companyInfo.Company.CompanyExtra.Timezone)
		//		logx.WithContext(l.ctx).Info("UsersRebateWorkflow systemTime(%+v) companyZone(%+v), rebate time between BeginTime(%+v) and EndTime(%+v)",
		//			time.Now(), companyZone, beginTime, endTime)
		//
		//		future := workflow.ExecuteChildWorkflow(ctx, l.UsersRebateChildWorkflowForCompany, companyInfo.Company.User.CompanyId, beginTime, endTime)
		//		futures = append(futures, future)
		//	}
		//}

		// 处理公司的退水明细
		future := workflow.ExecuteChildWorkflow(ctx, l.UsersRebateChildWorkflowForCompany, companyInfo.Company.User.CompanyId)
		futures = append(futures, future)
	}

	// 等待child workflow任务执行结束
	for _, f := range futures {
		if f == nil {
			continue
		}
		if err = f.Get(ctx, nil); err != nil {
			wfLogger.Error("UsersRebateWorkflow failed: %v", err)
			return err
		}
	}
	return nil
}

func (l *UsersRebateLogic) ListUserRebateRecordForCompanyActivity(ctx context.Context, companyId int64) ([]*cashFlow.RebateRecordDetail, error) {
	logx.WithContext(l.ctx).Infof("ListUserRebateRecordForCompanyActivity 开启退水任务-获取退水明细 companyId(%+v) ", companyId)

	if companyId <= 0 {
		logx.WithContext(l.ctx).Errorf("ListUserRebateRecordForCompanyActivity Check Param Error, InParam companyId(%+v)", companyId)
		return nil, errors.New(svcErr.ErrorParamTxt)
	}
	resRebateRecords, err := l.svcCtx.RpcCli.CashFlowRpcClient().GetPendingRebateRecord(l.ctx, &cashFlow.GetPendingRebateRecordRequest{
		CompanyId: companyId,
	})
	logx.WithContext(l.ctx).Infof("ListUserRebateRecordForCompanyActivity 开启退水任务-获取退水明细 companyId(%+v)，resRebateRecords(%+v) ", companyId, resRebateRecords)

	if err != nil {
		logx.WithContext(l.ctx).Errorf("ListUserRebateRecordForCompanyActivity GetPendingRebateRecord companyId(%+v) , err(%+v)",
			companyId, err)
		return nil, errors.New(svcErr.ErrorRpcServiceTxt)
	}

	var resDetails []*cashFlow.RebateRecordDetail
	if len(resRebateRecords.List) > 0 {
		for _, v := range resRebateRecords.List {
			if utils.StrToDecimal(v.TotalAmount).LessThanOrEqual(decimal.Zero) {
				continue
			}
			resDetails = append(resDetails, v)
		}
	}

	logx.WithContext(l.ctx).Infof("ListUserRebateRecordForCompanyActivity: Rebate Records list length(%+v) In companyId(%+v)", len(resDetails), companyId)
	return resDetails, nil
}

func (l *UsersRebateLogic) UsersRebateChildWorkflowForCompany(ctx workflow.Context, companyId int64) error {
	logx.WithContext(l.ctx).Infof("UsersRebateChildWorkflowForCompany  companyId(%+v) 开启退水任务", companyId)

	ctx = workflow.WithActivityOptions(ctx, l.UsersRebateActivityOptions())
	var details []*cashFlow.RebateRecordDetail
	// 获取公司 待派发明细
	err := workflow.ExecuteActivity(ctx, l.ListUserRebateRecordForCompanyActivity, companyId).Get(ctx, &details)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("ListMemberRebateRecordForCompanyActivity by companyId(%+v) error(%+v)", companyId, err)
		return err
	}
	logx.WithContext(l.ctx).Infof("Before 获取公司待派发明细 ExecuteUserRebateDailyActivity companyId(%+v) details(%+v)", companyId, details)

	//2.派发执行
	for _, record := range details {
		ctx = workflow.WithActivityOptions(ctx, l.UsersRebateActivityOptions())
		logx.WithContext(l.ctx).Infof("ready for ExecuteUserRebateDailyActivity companyId(%+v) userId(%+v) totalAmount(%+v)", companyId, record.UserId, record.TotalAmount)
		var rebateTransactionId string // 用户每日退水批次序列号(此变量相同的值标识记录参与在同批次退水中)
		// 派发处理
		err = workflow.ExecuteActivity(ctx, l.ExecuteUserRebateDailyActivity, companyId, record.UserId, record.Currency, record.TotalAmount).Get(ctx, &rebateTransactionId)
		if err != nil {
			logx.WithContext(l.ctx).Errorf("ExecuteActivity 派发执行 ExecuteUserRebateDailyActivity companyId(%+v) userId(%+v) totalAmount(%+v) error(%+v)", companyId, record.UserId, record.TotalAmount, err)
			return err
		}

		// 更新明细状态
		var ackRebateTxId string
		err = workflow.ExecuteActivity(ctx, l.UpdateUserRebateRecordDailyActivity, record, rebateTransactionId).Get(ctx, &ackRebateTxId)
		if err != nil {
			logx.WithContext(l.ctx).Errorf("ExecuteActivity 更新明细状态 UpdateUserRebateRecordDailyActivity userId(%+v) totalAmount(%+v) error(%+v)", record.UserId, record.TotalAmount, err)
			return err
		}
	}

	logx.WithContext(l.ctx).Infof("After member Rebate Record Activity exec ok, companyId(%+v), rebateRecords length(%+v)", companyId, len(details))
	return nil
}

// ExecuteUserRebateDailyActivity 执行具体退水操作
func (l *UsersRebateLogic) ExecuteUserRebateDailyActivity(ctx context.Context, companyId int64, userId int64, currency string, totalAmount string) (string, error) {
	logx.WithContext(l.ctx).Infof("ExecuteUserRebateDailyActivity 开启退水任务-执行退水操作 companyId(%+v),userId(%+v),currency(%+v),totalAmount(%+v) ", companyId, userId, currency, totalAmount)

	var orderList []*cashFlow.RebateDepositOrder

	orderList = append(orderList, &cashFlow.RebateDepositOrder{
		CompanyId:  companyId,
		UserId:     userId,
		Amount:     totalAmount,
		Currency:   currency,
		WalletType: cashFlow.WalletType_WalletTypeCash,
	})

	// 因为只是创建一个订单记录，因此应答数据也只有一条记录
	resDepositOrderInf, err := l.svcCtx.RpcCli.CashFlowRpcClient().BatchCreateRebateDepositOrder(l.ctx, &cashFlow.BatchCreateRebateDepositOrderRequest{List: orderList})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("ExecuteUserRebateDailyActivity BatchCreateRebateDepositOrder companyId(%+v) userId(%+v) err(%+v)", companyId, userId, err)
		return "", errors.New(svcErr.ErrorRpcServiceTxt)
	}

	if len(resDepositOrderInf.List) > 0 {
		logx.WithContext(l.ctx).Infof("ExecuteUserRebateDailyActivity BatchCreateRebateDepositOrder rebateTransactionId(%+v)", resDepositOrderInf.List[0])
		return resDepositOrderInf.List[0], nil
	}

	// throw exception
	logx.WithContext(l.ctx).Errorf("ExecuteUserRebateDailyActivity BatchCreateRebateDepositOrder companyId(%+v) userId(%+v), len(resDepositOrderInf.List) is %+v", companyId, userId, len(resDepositOrderInf.List))
	return "", errors.New(svcErr.ErrorRpcServiceTxt)
}

// UpdateUserRebateRecordDailyActivity 执行具体退水操作
func (l *UsersRebateLogic) UpdateUserRebateRecordDailyActivity(ctx context.Context, record *cashFlow.RebateRecordDetail, ackRebateTxId string) (string, error) {
	logx.WithContext(l.ctx).Infof("UpdateUserRebateRecordDailyActivity 开启退水任务-更新明细状态 ackRebateTxId(%+v),record(%+v)", ackRebateTxId, record)

	curTime := time.Now()
	if len(record.Items) <= 0 {
		logx.WithContext(l.ctx).Errorf("UpdateUserRebateRecordDailyActivity len(record.Items)=%+v, Param Check err", len(record.Items))
		return "", errors.New(svcErr.ErrorParamTxt)
	}

	var ids []int64
	for _, item := range record.Items {
		ids = append(ids, item.Id)
	}

	resUpdateRecords, err := l.svcCtx.RpcCli.CashFlowRpcClient().BatchUpdateRebateRecord(l.ctx, &cashFlow.BatchUpdateRebateRecordRequest{
		UserId:              record.UserId,
		Currency:            record.Currency,
		Ids:                 ids,
		RebateTransactionId: ackRebateTxId,
		DispatchStatus:      int32(cashFlow.RebateRecordDispatchStatus_RebateDispatchStatusCompleted), // 成功
		TransactionTime:     curTime.Unix(),                                                           // 交易时间
	})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("UpdateUserRebateRecordDailyActivity BatchUpdateRebateRecord userId(%+v) err(%+v)", record.UserId, err)
		return "", errors.New(svcErr.ErrorRpcServiceTxt)
	} else if resUpdateRecords.BaseResp.Code != svcErr.Success {
		return "", errors.New(resUpdateRecords.BaseResp.Message)
	}

	return resUpdateRecords.AckRebateTransactionId, nil
}

func (l *UsersRebateLogic) ListCompanyElementInfoActivity(ctx context.Context) ([]*users.CompanyElementInfo, error) {
	// 1. 获取全平台公司列表
	resCompanyList, err := l.svcCtx.RpcCli.UserRpcClient().GetCompanyList(l.ctx, &users.GetCompanyListRequest{})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("ListCompanyElementInfoActivity failed: %v", err)
		return nil, errors.New(svcErr.ErrorRpcServiceTxt)
	}
	if resCompanyList.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("ListCompanyElementInfoActivity MsgCode error, Msg: %v", resCompanyList.BaseResp.Message)
		return nil, errors.New(resCompanyList.BaseResp.Message)
	}

	companyIds := make([]int64, 0)
	companyInfoList := make([]*users.CompanyElementInfo, 0)
	for _, item := range resCompanyList.ElementList {
		companyInfoList = append(companyInfoList, item)
		companyIds = append(companyIds, item.Company.User.CompanyId)
	}

	logx.WithContext(l.ctx).Infof("ListCompanyElementInfoActivity companyIds=%v", companyIds)
	return companyInfoList, nil
}
