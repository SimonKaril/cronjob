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

	c.Start()
	logx.Infof("cronjob started successfully")
	select {}
}
