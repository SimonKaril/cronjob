package scheduler

import (
	"git.168tzi.com/cash/common/utils"
	"git.168tzi.com/cash/cronjob/base"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"git.168tzi.com/cash/cronjob/internal/task"
)

func Start(ctx *svc.ServiceContext) {

	defer utils.LogPanic(false)

	c := task.NewCronTask(ctx)

	// 时区相关的任务
	for _, tz := range base.Timezones {
		c.TimezoneTask(tz)
	}

	// 其他类型的任务
	// todo: add your cron task here

	c.Start()
	select {}
}
