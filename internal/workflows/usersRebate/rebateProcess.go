package usersRebate

import (
	"context"
	"fmt"
	"git.168tzi.com/cash/common/protocol/cashFlow"
	"git.168tzi.com/cash/common/protocol/finance"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/cronjob/base"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"github.com/pkg/errors"
	"github.com/shopspring/decimal"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/service"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"time"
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
	if ctx.Config.Mode != service.ProMode {
		checkInterval = ctx.Config.CronjobInterval.UsersRebateCheckIntervalForTesting
	} else {
		checkInterval = ctx.Config.CronjobInterval.UsersRebateCheckInterval
	}

	options := client.StartWorkflowOptions{
		ID:           fmt.Sprintf("users_rebate_parent_workflow_mode_%v", ctx.Config.Mode),
		TaskQueue:    UsersRebateWorkflowQueue,
		CronSchedule: checkInterval,
	}
	_, err := l.svcCtx.TemporalCli.ExecuteWorkflow(l.ctx, options, l.UsersRebateWorkflow, ctx.Config.Mode, ctx.Config.CronjobInterval.UsersRebateCompanyTimeZoneHourClock)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("Unable to start ResetBalanceWorkflow err(%+v)", err)
	}

	return err
}

func (l *UsersRebateLogic) UsersRebateWorkflow(ctx workflow.Context, mode string, memberRebateCompanyTimeZoneHourClock int) error {
	var companyInfoList []*users.CompanyElementInfo
	ctx = workflow.WithActivityOptions(ctx, l.UsersRebateActivityOptions())
	wfLogger := workflow.GetLogger(ctx)

	err := workflow.ExecuteActivity(ctx, l.ListCompanyElementInfoActivity).Get(ctx, &companyInfoList)
	if err != nil {
		wfLogger.Error("ExecuteActivity ListCompanyElementInfoActivity error(%+v)", err)
		return err
	}

	var futures []workflow.ChildWorkflowFuture
	for _, companyInfo := range companyInfoList {
		ctx = workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
			WorkflowID: fmt.Sprintf("users_rebate_child_workflow_companyId_%v", companyInfo.Company.User.CompanyId),
			TaskQueue:  UsersRebateWorkflowQueue,
		})
		if mode != service.ProMode {
			// 非生产环境,按照东八区时间获取上一天的返水记录进行处理
			yesterday := time.Now().AddDate(0, 0, -1)
			beginTime := base.GetStartOfDayByTimezone(l.ctx, yesterday, "Asia/Shanghai")
			endTime := base.GetEndOfDayByTimezone(l.ctx, yesterday, "Asia/Shanghai")
			companyId := companyInfo.Company.User.CompanyId
			logx.WithContext(l.ctx).Infof("UsersRebateWorkflow systemTime(%+v), rebate time between BeginTime(%+v) and EndTime(%+v)", time.Now(), beginTime, endTime)

			future := workflow.ExecuteChildWorkflow(ctx, l.UsersRebateChildWorkflowForCompany, companyId, beginTime, endTime)
			futures = append(futures, future)
		} else {
			// 当前系统时区时间转换到公司所对应的时区时间
			companyZone, _ := time.LoadLocation(companyInfo.Company.CompanyExtra.Timezone)
			hours, _, _ := time.Now().In(companyZone).Clock()

			if hours == memberRebateCompanyTimeZoneHourClock {
				// 默认早上8点统计上一天【UnixMilli】的00：00：00到 23：59：59的返水金额
				yesterday := time.Now().AddDate(0, 0, -1)
				beginTime, endTime := base.GetStartAndEndOfDayByTimezone(l.ctx, yesterday, companyInfo.Company.CompanyExtra.Timezone)
				logx.WithContext(l.ctx).Info("UsersRebateWorkflow systemTime(%+v) companyZone(%+v), rebate time between BeginTime(%+v) and EndTime(%+v)",
					time.Now(), companyZone, beginTime, endTime)

				future := workflow.ExecuteChildWorkflow(ctx, l.UsersRebateChildWorkflowForCompany, companyInfo.Company.User.CompanyId, beginTime, endTime)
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
			wfLogger.Error("UsersRebateWorkflow failed: %v", err)
			return err
		}
	}
	return nil
}

func (l *UsersRebateLogic) ListUserRebateRecordForCompanyActivity(ctx context.Context, companyId int64, beginTime int64, endTime int64) ([]*cashFlow.RebateRecordDetail, error) {
	if companyId <= 0 || beginTime <= 0 || endTime <= 0 || beginTime > endTime {
		logx.WithContext(l.ctx).Errorf("ListUserRebateRecordForCompanyActivity Check Param Error, InParam companyId(%+v) beginTime(%+v) endTime(%+v)", companyId, beginTime, endTime)
		return nil, errors.New(svcErr.ErrorParamTxt)
	}
	resRebateRecords, err := l.svcCtx.RpcCli.CashFlowRpcClient().GetPendingRebateRecordInf(l.ctx, &cashFlow.GetPendingRebateRecordInfRequest{
		CompanyId: companyId,
		BeginTime: beginTime,
		EndTime:   endTime,
	})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("ListUserRebateRecordForCompanyActivity GetPendingRebateRecordInf companyId(%+v) beginTime(%+v) endTime(%+v), err(%+v)",
			companyId, beginTime, endTime, err)
		return nil, errors.New(svcErr.ErrorRpcServiceTxt)
	}

	var resDetails []*cashFlow.RebateRecordDetail
	if len(resRebateRecords.List) > 0 {
		resDetails = append(resDetails, resRebateRecords.List...)
	}

	logx.WithContext(l.ctx).Infof("ListUserRebateRecordForCompanyActivity: Rebate Records list length(%+v) In companyId(%+v)", len(resDetails), companyId)
	return resDetails, nil
}

func (l *UsersRebateLogic) UsersRebateChildWorkflowForCompany(ctx workflow.Context, companyId int64, beginTime int64, endTime int64) error {
	// 1.找到该公司的上一天的所有用户的model.RebateRecord记录
	ctx = workflow.WithActivityOptions(ctx, l.UsersRebateActivityOptions())
	var details []*cashFlow.RebateRecordDetail

	err := workflow.ExecuteActivity(ctx, l.ListUserRebateRecordForCompanyActivity, companyId, beginTime, endTime).Get(ctx, &details)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("ListMemberRebateRecordForCompanyActivity by companyId(%+v) error(%+v)", companyId, err)
		return err
	}
	logx.WithContext(l.ctx).Infof("Before ExecuteUserRebateDailyActivity length memberIds is %+v", len(details))

	//2.给用户发放上一个工作日的退水资金
	if len(details) > 0 {
		for _, record := range details {
			ctx = workflow.WithActivityOptions(ctx, l.UsersRebateActivityOptions())
			logx.WithContext(l.ctx).Infof("ready for ExecuteUserRebateDailyActivity companyId(%+v) userId(%+v) totalAmount(%+v)", companyId, record.UserId, record.TotalAmount)
			var rebateTransactionId string // 用户每日退水批次序列号(此变量相同的值标识记录参与在同批次退水中)
			err = workflow.ExecuteActivity(ctx, l.ExecuteUserRebateDailyActivity, companyId, record.UserId, record.Currency, record.TotalAmount).Get(ctx, &rebateTransactionId)
			if err != nil {
				logx.WithContext(l.ctx).Errorf("ExecuteActivity ExecuteUserRebateDailyActivity companyId(%+v) userId(%+v) totalAmount(%+v) error(%+v)", companyId, record.UserId, record.TotalAmount, err)
				return err
			}

			// 标记此处处理的退水记录
			var ackRebateTxId string
			err = workflow.ExecuteActivity(ctx, l.UpdateUserRebateRecordDailyActivity, companyId, record, rebateTransactionId).Get(ctx, &ackRebateTxId)
			if err != nil {
				logx.WithContext(l.ctx).Errorf("ExecuteActivity UpdateUserRebateRecordDailyActivity companyId(%+v) userId(%+v) totalAmount(%+v) error(%+v)", companyId, record.UserId, record.TotalAmount, err)
				return err
			}
		}
	}

	logx.WithContext(l.ctx).Infof("After member Rebate Record Activity exec ok, companyId(%+v), rebateRecords length(%+v)", companyId, len(details))
	return nil
}

// ExecuteUserRebateDailyActivity 执行具体退水操作
func (l *UsersRebateLogic) ExecuteUserRebateDailyActivity(ctx context.Context, companyId int64, userId int64, currency string, totalAmount string) (string, error) {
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

	if resDepositOrderInf != nil && len(resDepositOrderInf.List) > 0 {
		// 真正执行给钱包加钱
		var depositOrders []*finance.DepositOrder
		depositOrders = append(depositOrders, &finance.DepositOrder{
			UserId:             userId,
			Currency:           currency,
			Amount:             totalAmount,
			Type:               finance.WalletType(cashFlow.WalletType_WalletTypeCash),
			SubTransactionType: finance.SubTransactionDepositType_TypeDeposit_RebateOrder,
			RequireAmountFlow:  decimal.Zero.String(),
			CompanyId:          companyId,
			TransactionId:      resDepositOrderInf.List[0],
		})
		_, err = l.svcCtx.RpcCli.FinanceRpcClient().DepositBatch(l.ctx, &finance.DepositBatchRequest{List: depositOrders})
		if err != nil {
			logx.WithContext(l.ctx).Errorf("ExecuteUserRebateDailyActivity DepositBatch companyId(%+v) userId(%+v) err(%+v)", companyId, userId, err)
			return "", errors.New(svcErr.ErrorRpcServiceTxt)
		}
		return resDepositOrderInf.List[0], nil
	}

	// throw exception
	return "", errors.New(svcErr.ErrorRpcServiceTxt)
}

// UpdateUserRebateRecordDailyActivity 执行具体退水操作
func (l *UsersRebateLogic) UpdateUserRebateRecordDailyActivity(ctx context.Context, companyId int64, record *cashFlow.RebateRecordDetail, ackRebateTxId string) (string, error) {
	if companyId <= 0 || len(record.Items) <= 0 {
		logx.WithContext(l.ctx).Errorf("UpdateUserRebateRecordDailyActivity companyId(%+v) len(record.Items)=%+v, Param Check err", companyId, len(record.Items))
		return "", errors.New(svcErr.ErrorParamTxt)
	}

	var ids []int64
	for _, item := range record.Items {
		ids = append(ids, item.Id)
	}

	err := l.svcCtx.DBOperator.RebateRecordDao.BatchUpdateTransactionIdField(l.ctx, record.UserId, record.Currency, ids, ackRebateTxId)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("BatchUpdateTransactionIdField userId(%+v) ids(%+v), mysql update err(%+v)", record.UserId, ids, err)
		return "", errors.New(svcErr.ErrorMysqlTxt)
	}

	return ackRebateTxId, nil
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
