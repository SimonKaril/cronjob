package workflows

import (
	"git.168tzi.com/cash/cronjob/internal/svc"
	"git.168tzi.com/cash/cronjob/internal/workflows/memberVip"
	"github.com/zeromicro/go-zero/core/logx"
	"go.temporal.io/sdk/worker"
)

func NewWorkers(ctx *svc.ServiceContext) {
	workers := make([]worker.Worker, 0)
	// 注册工作流及活动

	vipLogic := memberVip.NewVipLogic(ctx)
	// 会员晋级保级降级任务
	levelChangeWorker := worker.New(ctx.TemporalCli, memberVip.VipLevelChangeWorkflowQueue, worker.Options{})
	levelChangeWorker.RegisterWorkflow(vipLogic.VipLevelChangeWorkflow)

	levelChangeWorker.RegisterActivity(vipLogic)
	workers = append(workers, levelChangeWorker)
	// 晋级彩金派发任务
	promotionBonusWorker := worker.New(ctx.TemporalCli, memberVip.VipPromotionBonusWorkflowQueue, worker.Options{})
	promotionBonusWorker.RegisterWorkflow(vipLogic.VipPromotionBonus)
	promotionBonusWorker.RegisterActivity(vipLogic)
	workers = append(workers, promotionBonusWorker)
	singleBonusWorker := worker.New(ctx.TemporalCli, memberVip.SingleCompanyPromotionBonusWorkflowQueue, worker.Options{})
	singleBonusWorker.RegisterWorkflow(vipLogic.SingleCompanyPromotionBonus)
	singleBonusWorker.RegisterActivity(vipLogic)
	workers = append(workers, singleBonusWorker)
	// 返现派发任务
	cashbackDistributionWorker := worker.New(ctx.TemporalCli, memberVip.VipCashbackDistributionWorkflowQueue, worker.Options{})
	cashbackDistributionWorker.RegisterWorkflow(vipLogic.CashbackDistribution)
	cashbackDistributionWorker.RegisterActivity(vipLogic)
	workers = append(workers, cashbackDistributionWorker)
	singleCashbackWorker := worker.New(ctx.TemporalCli, memberVip.SingleCompanyCashbackDistributionWorkflowQueue, worker.Options{})
	singleCashbackWorker.RegisterWorkflow(vipLogic.SingleCompanyCashbackDistribution)
	singleCashbackWorker.RegisterActivity(vipLogic)
	workers = append(workers, singleCashbackWorker)

	// 其他任务可继续添加

	// 启动worker
	for _, w := range workers {
		if err := w.Start(); err != nil {
			logx.Severe("start worker error: %v", err)
			panic(err)
		}
	}
}
