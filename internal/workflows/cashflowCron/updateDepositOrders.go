package cashflowCron

import (
	"context"
	"fmt"
	"git.168tzi.com/cash/common/protocol/cashFlow"
	"git.168tzi.com/cash/common/trace"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"github.com/zeromicro/go-zero/core/logx"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
)

const (
	UpdateDepositOrdersWorkflowQueue = "update-deposit-orders-Workflow-queue"
)

type UpdateDepositOrdersLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewUpdateDepositOrdersLogic(svcCtx *svc.ServiceContext) *UpdateDepositOrdersLogic {
	return &UpdateDepositOrdersLogic{
		ctx:    trace.RecreateTraceContext(context.Background(), trace.Params{}),
		svcCtx: svcCtx,
	}
}

func (l *UpdateDepositOrdersLogic) UpdateDepositOrdersWorkflow(ctx workflow.Context) error {
	logx.WithContext(l.ctx).Info("UpdateDepositOrdersTask UpdateDepositOrdersLogic.CreateCurrencyRealTimeExchangeWorkflow")
	res, err := l.svcCtx.RpcCli.CashFlowRpcClient().UpdateDepositOrders(l.ctx, &cashFlow.UpdateDepositOrdersReq{})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("UpdateDepositOrdersTask UpdateDepositOrdersByCoingecko %+v", err)
		return err
	}
	logx.WithContext(l.ctx).Infof("UpdateDepositOrdersTask UpdateDepositOrdersWorkflow res:%+v", res)
	return nil
}

func (l *UpdateDepositOrdersLogic) StartUpdateDepositOrdersTask(ctx *svc.ServiceContext) error {
	var checkInterval string
	checkInterval = ctx.Config.CronjobInterval.UpdateDepositOrdersInterval
	logx.WithContext(l.ctx).Infof("UpdateDepositOrdersTask StartUpdateDepositOrdersTask %+v", checkInterval)

	options := client.StartWorkflowOptions{
		ID:           fmt.Sprintf("update-deposit-orders-Workflow_model_%v", ctx.Config.Mode),
		TaskQueue:    UpdateDepositOrdersWorkflowQueue,
		CronSchedule: checkInterval,
	}
	_, err := l.svcCtx.TemporalCli.ExecuteWorkflow(l.ctx, options, l.UpdateDepositOrdersWorkflow)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("UpdateDepositOrdersTask Unable to start StartUpdateDepositOrdersTask err(%+v)", err)
	}
	logx.WithContext(l.ctx).Infof("UpdateDepositOrdersTask StartUpdateDepositOrdersTask end")
	return err
}
