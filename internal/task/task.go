package task

import (
	"fmt"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/utils"
	"git.168tzi.com/cash/cronjob/base"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"git.168tzi.com/cash/cronjob/internal/task/balanceReset"
	"git.168tzi.com/cash/cronjob/internal/task/memberVip"
	"github.com/robfig/cron/v3"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/service"
	"time"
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
	logx.Infof("BalanceResetTask trace, mode=%v", c.ctx.Config.Mode)
	if c.ctx.Config.Mode == service.DevMode || c.ctx.Config.Mode == service.TestMode {
		// 每间隔时长做一次重置操作，不区分公司
		_, err := c.AddFunc(c.ctx.Config.CronjobInterval.BalanceResetCheckIntervalForTesting, func() {
			defer utils.LogPanic(false)
			l := balanceReset.NewBalanceResetLogic(c.ctx)
			companyList := l.ListCompanyElementInfo()

			for _, company := range companyList {
				if company.Company.User.CompanyMode == int32(users.CompanyMode_Credit) {
					logx.Infof("BalanceResetTask trace, range companyList, companyId=%v, mode=%v", company.Company.User.CompanyId, c.ctx.Config.Mode)
					l.ExecResetBalanceTask(company) // 无需按照公司的时区去做检查
				}
			}
		})
		if err != nil {
			logx.Severef("BalanceResetTask AddFunc failed, mode=%v, error: %v", c.ctx.Config.Mode, err)
			panic(0)
		}
	} else {
		// 1.每隔1H且00分钟时执行一次余额重置检测任务
		_, err := c.AddFunc(c.ctx.Config.CronjobInterval.BalanceResetCheckInterval, func() {
			defer utils.LogPanic(false)
			l := balanceReset.NewBalanceResetLogic(c.ctx)

			// 2. 获取公司的当前时区,将当前系统时间转换为对应公司所在时区
			companyList := l.ListCompanyElementInfo()
			logx.Infof("BalanceResetTask trace, mode=%v, len(companyList)=%v", c.ctx.Config.Mode, len(companyList))

			for _, company := range companyList {
				if company.Company.User.CompanyMode == int32(users.CompanyMode_Credit) {
					companyZone, _ := time.LoadLocation(company.Company.CompanyExtra.Timezone)
					hours, _, _ := time.Now().In(companyZone).Clock()

					if hours == c.ctx.Config.CronjobInterval.CompanyTimeZoneHourClock {
						logx.Infof("BalanceResetTask trace [sysLoalTime=%v, mode=%v], [companyZone=%v, companyHours=%v]",
							time.Now(), c.ctx.Config.Mode, companyZone, hours)

						// 为该公司所设置时区的时钟点，配置默认0点，需要执行该公司的余额重置操作
						l.ExecResetBalanceTask(company)
					}
				}
			}
		})
		if err != nil {
			logx.Severef("BalanceResetTask AddFunc failed, mode=%v, error: %v", c.ctx.Config.Mode, err)
			panic(0)
		}
	}
}
