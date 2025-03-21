package scheduler

import (
	"git.168tzi.com/cash/cronjob/internal/svc"
	"git.168tzi.com/cash/cronjob/internal/task"
	"github.com/zeromicro/go-zero/core/logx"
)

func Start(ctx *svc.ServiceContext) {

	c := task.NewCronTask(ctx)
	// 会员vip相关任务
	task.MemberVipTask(c)
	// 根据公司的时区重置信用模式的会员的余额
	task.BalanceResetTask(c)
	// 其他任务可继续添加task
	c.Start()
	logx.Infof("cronjob started successfully")
	select {}
}
