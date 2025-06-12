package scheduler

import (
	"git.168tzi.com/cash/cronjob/internal/svc"
	"git.168tzi.com/cash/cronjob/internal/workflows"
	"github.com/zeromicro/go-zero/core/logx"
)

func Start(ctx *svc.ServiceContext) {

	// 启动worker
	workflows.NewWorkers(ctx)
	// 会员vip相关任务
	workflows.MemberVipTask(ctx)
	// 根据公司的时区重置信用模式的会员的余额
	workflows.BalanceResetTask(ctx)
	// 代理返佣定时任务
	workflows.AgentTask(ctx)
	// 清理过期游客数据
	workflows.ClearGuestTask(ctx)
	// 其他任务可继续添加task
	logx.Infof("cronjob started successfully")
	select {}
}
