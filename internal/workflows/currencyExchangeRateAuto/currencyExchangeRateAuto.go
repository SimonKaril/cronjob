package currencyExchangeRateAuto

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
	CurrencyExchangeRateAutoWorkflowQueue = "currency-exchange-rate-auto-Workflow-queue"
)

type CurrencyExchangeRateAutoLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewCurrencyExchangeRateAutoLogic(svcCtx *svc.ServiceContext) *CurrencyExchangeRateAutoLogic {
	return &CurrencyExchangeRateAutoLogic{
		ctx:    trace.RecreateTraceContext(context.Background(), trace.Params{}),
		svcCtx: svcCtx,
	}
}

func (l *CurrencyExchangeRateAutoLogic) CurrencyExchangeRateAutoWorkflow(ctx workflow.Context) error {
	logx.WithContext(l.ctx).Info("CurrencyExchangeRateAutoTask CurrencyExchangeRateAutoLogic.CreateCurrencyRealTimeExchangeWorkflow")
	res, err := l.svcCtx.RpcCli.CurrencyRpcClient().GetCurrencyExchangeRateAuto(l.ctx, &currency.GetCurrencyExchangeRateAutoRequest{})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("CurrencyExchangeRateAutoTask CurrencyExchangeRateAutoByCoingecko %+v", err)
		return err
	}
	logx.WithContext(l.ctx).Infof("CurrencyExchangeRateAutoTask CurrencyExchangeRateAutoWorkflow res:%+v", res)
	return nil
}

func (l *CurrencyExchangeRateAutoLogic) StartCurrencyExchangeRateAutoTask(ctx *svc.ServiceContext) error {
	var checkInterval string
	checkInterval = ctx.Config.CronjobInterval.CurrencyExchangeRateAutoInterval
	logx.WithContext(l.ctx).Infof("CurrencyExchangeRateAutoTask StartCurrencyExchangeRateAutoTask %+v", checkInterval)
	options := client.StartWorkflowOptions{
		ID:           fmt.Sprintf("currency-exchange-rate-auto-Workflow_model_%v", ctx.Config.Mode),
		TaskQueue:    CurrencyExchangeRateAutoWorkflowQueue,
		CronSchedule: checkInterval,
	}
	_, err := l.svcCtx.TemporalCli.ExecuteWorkflow(l.ctx, options, l.CurrencyExchangeRateAutoWorkflow)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("CurrencyExchangeRateAutoTask Unable to start StartCurrencyExchangeRateAutoTask err(%+v)", err)
	}
	logx.WithContext(l.ctx).Infof("CurrencyExchangeRateAutoTask StartCurrencyExchangeRateAutoTask end")
	return err
}
