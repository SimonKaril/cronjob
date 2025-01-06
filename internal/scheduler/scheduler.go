package scheduler

import (
	"git.168tzi.com/cash/common/utils"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"git.168tzi.com/cash/cronjob/internal/task"
)

func Start(ctx *svc.ServiceContext) {

	defer utils.LogPanic(false)

	c := task.NewCronTask(ctx)

	// 会员vip相关任务
	task.MemberVipTask(c)

	c.Start()
	select {}
}
