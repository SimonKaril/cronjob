package task

import (
	"fmt"

	"git.168tzi.com/cash/common/utils"

	"git.168tzi.com/cash/cronjob/base"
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

func MemberVipTask(c *cronTask) {

	// 时区相关的任务
	for _, tz := range base.Timezones {
		// 会员晋级保级降级任务(每天凌晨12点)
		_, err := c.AddFunc(fmt.Sprintf("CRON_TZ=%s %s", tz, c.ctx.Config.CronjobInterval.VipLevelChangeInterval), func() {
			defer utils.LogPanic(false)
			l := memberVip.NewVipLogic(c.ctx)
			l.VipLevelChange(tz)
		})
		if err != nil {
			logx.Severef("add timezone task error: %v", err)
			panic(0)
		}
	}
	// 其他类型的任务
	// 返现派发任务(每30分钟)
	_, err := c.AddFunc(c.ctx.Config.CronjobInterval.CashbackDistributionInterval, func() {
		defer utils.LogPanic(false)
		l := memberVip.NewVipLogic(c.ctx)
		l.CashbackDistribution()
	})
	if err != nil {
		logx.Severef("add CashbackDistribution task error: %v", err)
		panic(0)
	}

	// 晋级彩金派发任务(每30分钟)
	_, err = c.AddFunc(c.ctx.Config.CronjobInterval.VipPromotionBonusInterval, func() {
		defer utils.LogPanic(false)
		l := memberVip.NewVipLogic(c.ctx)
		l.VipPromotionBonus()
	})
	if err != nil {
		logx.Severef("add VipPromotionBonus task error: %v", err)
		panic(0)
	}
}
