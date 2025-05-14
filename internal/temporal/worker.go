package temporal

import (
	"git.168tzi.com/cash/cronjob/internal/svc"
	"go.temporal.io/sdk/worker"
)

// temporal workflow task queue
const (
	VipLevelChangeTaskQueue          = "vip-level-change-task-queue"
	VipPromotionBonusTaskQueue       = "vip-promotion-bonus-task-queue"
	VipCashbackDistributionTaskQueue = "vip-cashback-distribution-task-queue"
)

func NewWorkers(ctx *svc.ServiceContext) {
	workers := make([]worker.Worker, 0)
	// 注册工作流及活动

	// 会员晋级保级降级任务
	levelChangeWorker := worker.New(ctx.TemporalCli, VipLevelChangeTaskQueue, worker.Options{})

	// 晋级彩金派发任务
	promotionBonusWorker := worker.New(ctx.TemporalCli, VipPromotionBonusTaskQueue, worker.Options{})

	// 返现派发任务
	cashbackDistributionWorker := worker.New(ctx.TemporalCli, VipCashbackDistributionTaskQueue, worker.Options{})
}
