package scheduler

import (
	"git.168tzi.com/cash/cronjob/internal/svc"
	"git.168tzi.com/cash/cronjob/internal/task"
	"github.com/zeromicro/go-zero/core/logx"
)

func Start(ctx *svc.ServiceContext) {

	// 会员vip相关任务
	c := task.NewCronTask(ctx)
	task.MemberVipTask(c)
	c.Start()

	// 根据公司的时区重置信用模式的会员的余额
	d := task.NewCronTask(ctx)
	task.BalanceResetTask(d)
	d.Start()

	logx.Infof("cronjob started successfully")
	select {}
}
