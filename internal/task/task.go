package task

import (
	"fmt"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"git.168tzi.com/cash/cronjob/internal/task/memberVip"
	"github.com/robfig/cron/v3"
	"github.com/zeromicro/go-zero/core/logx"
)

type cronTask struct {
	*cron.Cron
	ctx *svc.ServiceContext
}

func NewCronTask(ctx *svc.ServiceContext) *cronTask {
	return &cronTask{
		Cron: cron.New(),
		ctx:  ctx,
	}
}

func (c *cronTask) TimezoneTask(tz string) {
	// 返现派发任务(每天凌晨12点)
	_, err := c.AddFunc(fmt.Sprintf("CRON_TZ=%s %s", tz, "0 0 * * *"), func() {
		memberVip.CashbackDistribution(c.ctx, tz)
	})
	if err != nil {
		logx.Severef("add CashbackDistribution task error: %v", err)
	}

	// 晋级彩金派发任务(每天凌晨12点)
	_, err = c.AddFunc(fmt.Sprintf("CRON_TZ=%s %s", tz, "0 0 * * *"), func() {
		memberVip.VipPromotionBonus(c.ctx)
	})
	if err != nil {
		logx.Severef("add timezone task error: %v", err)
	}
	// 会员晋级保级降级任务(每天凌晨12点)
	_, err = c.AddFunc(fmt.Sprintf("CRON_TZ=%s %s", tz, "0 0 * * *"), func() {})
}
