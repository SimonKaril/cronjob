package task

import (
	"fmt"
	"git.168tzi.com/cash/cronjob/internal/task/balanceReset"
	"time"

	"git.168tzi.com/cash/common/utils"
	"git.168tzi.com/cash/cronjob/base"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"git.168tzi.com/cash/cronjob/internal/task/memberVip"
	"github.com/robfig/cron/v3"
	"github.com/zeromicro/go-zero/core/logx"
)

type CronTask struct {
	*cron.Cron
	ctx *svc.ServiceContext
}

func NewCronTask(ctx *svc.ServiceContext) *CronTask {
	return &CronTask{
		Cron: cron.New(),
		ctx:  ctx,
	}
}

func MemberVipTask(c *CronTask) {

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
	// 返现派发任务(每10分钟)
	_, err := c.AddFunc(c.ctx.Config.CronjobInterval.CashbackDistributionInterval, func() {
		defer utils.LogPanic(false)
		l := memberVip.NewVipLogic(c.ctx)
		l.CashbackDistribution()
	})
	if err != nil {
		logx.Severef("add CashbackDistribution task error: %v", err)
		panic(0)
	}

	// 晋级彩金派发任务(每10分钟)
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

func BalanceResetTask(c *CronTask) {
	// 1.每隔1H执行一次余额重置检测任务
	_, err := c.AddFunc(c.ctx.Config.CronjobInterval.BalanceResetCheckInterval, func() {
		defer utils.LogPanic(false)
		l := balanceReset.NewBalanceResetLogic(c.ctx)
		companyList := l.ResetBalanceProcess()
		now := time.Now()

		// 2. 获取公司的当前时区,将当前系统时间转换为对应公司所在时区
		for _, company := range companyList {
			companyZone, _ := time.LoadLocation(company.Company.CompanyExtra.Timezone)
			hours, _, _ := now.In(companyZone).Clock()
			if hours == c.ctx.Config.CronjobInterval.CompanyTimeZoneHourClock {
				// 为该公司所设置时区的时钟点，配置默认0点，需要执行该公司的余额重置操作
				l.ExecResetBalance(company)
			}
		}
	})
	if err != nil {
		logx.Severef("add ResetBalanceProcess task error: %v", err)
		panic(0)
	}
}
