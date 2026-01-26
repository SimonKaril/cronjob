package currencyCron

import (
	"context"
	"fmt"
	"git.168tzi.com/cash/common/protocol/currency"
	"git.168tzi.com/cash/common/trace"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"github.com/zeromicro/go-zero/core/logx"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
)

const (
	CreateCurrencyRealTimeExchangeRateWorkflowQueue = "create-currency-realTime-exchangeRateWorkflow-queue"
)

type CreateCurrencyRealTimeExchangeRateLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewCreateCurrencyRealTimeExchangeRateLogic(svcCtx *svc.ServiceContext) *CreateCurrencyRealTimeExchangeRateLogic {
	return &CreateCurrencyRealTimeExchangeRateLogic{
		ctx:    trace.RecreateTraceContext(context.Background(), trace.Params{}),
		svcCtx: svcCtx,
	}
}

func (l *CreateCurrencyRealTimeExchangeRateLogic) CreateCurrencyRealTimeExchangeRateWorkflow(ctx workflow.Context) error {
	logx.WithContext(l.ctx).Info("CreateCurrencyRealTimeExchangeRateTask CreateCurrencyRealTimeExchangeRateLogic.CreateCurrencyRealTimeExchangeWorkflow")
	logx.WithContext(l.ctx).Info("CreateCurrencyRealTimeExchangeRateTask CreateCurrencyRealTimeExchangeRateLogic.CreateCurrencyRealTimeExchangeWorkflow 11")
	res, err := l.svcCtx.RpcCli.CurrencyRpcClient().CreateCurrencyRealTimeExchangeRateByCoingecko(l.ctx, &currency.CreateCurrencyRealTimeExchangeRateByCoingeckoRequest{})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("CreateCurrencyRealTimeExchangeRateTask CreateCurrencyRealTimeExchangeRateByCoingecko %+v", err)
		return err
	}
	logx.WithContext(l.ctx).Infof("CreateCurrencyRealTimeExchangeRateTask CreateCurrencyRealTimeExchangeRateWorkflow res:%+v", res)
	return nil
}

func (l *CreateCurrencyRealTimeExchangeRateLogic) StartCreateCurrencyRealTimeExchangeRateTask(ctx *svc.ServiceContext) error {
	var checkInterval string
	checkInterval = ctx.Config.CronjobInterval.CreateCurrencyRealTimeExchangeRateInterval
	logx.WithContext(l.ctx).Infof("CreateCurrencyRealTimeExchangeRateTask StartCreateCurrencyRealTimeExchangeRateTask %+v", checkInterval)
	options := client.StartWorkflowOptions{
		ID:           fmt.Sprintf("create_currency_realTime_exchangeRateWorkflow_model_%v", ctx.Config.Mode),
		TaskQueue:    CreateCurrencyRealTimeExchangeRateWorkflowQueue,
		CronSchedule: checkInterval,
	}
	_, err := l.svcCtx.TemporalCli.ExecuteWorkflow(l.ctx, options, l.CreateCurrencyRealTimeExchangeRateWorkflow)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("CreateCurrencyRealTimeExchangeRateTask Unable to start StartCreateCurrencyRealTimeExchangeRateTask err(%+v)", err)
	}
	logx.WithContext(l.ctx).Infof("CreateCurrencyRealTimeExchangeRateTask StartCreateCurrencyRealTimeExchangeRateTask end")
	return err
}
