package workflows

import (
	"git.168tzi.com/cash/common/utils"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"git.168tzi.com/cash/cronjob/internal/workflows/balanceReset"
	"git.168tzi.com/cash/cronjob/internal/workflows/memberVip"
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

	l := memberVip.NewVipLogic(c.ctx)
	// 时区相关的任务
	for tz := range utils.AvailableTimezone {
		// 会员晋级保级降级任务(每天凌晨12点)
		err := l.StartVipLevelChangeWorkflow(tz)
		if err != nil {
			logx.Severef("add timezone workflows error: %v", err)
			panic(err)
		}
	}

	// 返现派发任务(每10分钟)
	if err := l.StartCashbackWorkflow(); err != nil {
		logx.Severef("add cashback workflows error: %v", err)
		panic(err)
	}

	// 晋级彩金派发任务(每10分钟)
	if err := l.StartVipPromotionWorkflow(); err != nil {
		logx.Severef("add promotion bonus workflows error: %v", err)
		panic(err)
	}
}

func BalanceResetTask(c *CronTask) {
	l := balanceReset.NewBalanceResetLogic(c.ctx)
	// 开启重置用户信用余额
	if err := l.StartResetBalanceWorkflow(c.ctx); err != nil {
		logx.Severef("StartResetBalanceWorkflow occur error: %v", err)
		panic(err)
	}
}
