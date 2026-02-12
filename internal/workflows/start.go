package workflows

import (
	"git.168tzi.com/cash/cronjob/internal/svc"
	"git.168tzi.com/cash/cronjob/internal/workflows/agent"
	"git.168tzi.com/cash/cronjob/internal/workflows/agentProfile"
	"git.168tzi.com/cash/cronjob/internal/workflows/balanceReset"
	"git.168tzi.com/cash/cronjob/internal/workflows/balanceSnapshot"
	"git.168tzi.com/cash/cronjob/internal/workflows/bankType"
	"git.168tzi.com/cash/cronjob/internal/workflows/cashflowCron"
	"git.168tzi.com/cash/cronjob/internal/workflows/clearGuest"
	"git.168tzi.com/cash/cronjob/internal/workflows/currencyCron"
	"git.168tzi.com/cash/cronjob/internal/workflows/currencyExchangeRateAuto"
	"git.168tzi.com/cash/cronjob/internal/workflows/games"
	"git.168tzi.com/cash/cronjob/internal/workflows/infiniteAgentRebate"
	"git.168tzi.com/cash/cronjob/internal/workflows/memberVip"
	"git.168tzi.com/cash/cronjob/internal/workflows/prizeExplosion"
	"git.168tzi.com/cash/cronjob/internal/workflows/userEvent"
	"git.168tzi.com/cash/cronjob/internal/workflows/usersRebate"
	"git.168tzi.com/cash/cronjob/internal/workflows/vnCreditBalanceReset"
	"github.com/zeromicro/go-zero/core/logx"
)

func MemberVipTask(ctx *svc.ServiceContext) {

	l := memberVip.NewVipLogic(ctx)

	// 时区相关的任务
	for _, tz := range ctx.Timezones {
		// 会员晋级保级降级任务(每天凌晨12点)
		if err := l.StartVipLevelChangeWorkflow(tz); err != nil {
			logx.Severef("add timezone workflows error: %v", err)
			panic(err)
		}
		// 返现派发任务(每10分钟)
		if err := l.StartCashbackWorkflow(tz); err != nil {
			logx.Severef("add cashback workflows error: %v", err)
			panic(err)
		}
	}

	// 晋级彩金派发任务(每10分钟)
	if err := l.StartVipPromotionWorkflow(); err != nil {
		logx.Severef("add promotion bonus workflows error: %v", err)
		panic(err)
	}
}

func AgentTask(ctx *svc.ServiceContext) {
	l := agent.NewAgentCommission(ctx)
	for _, tz := range ctx.Timezones {
		if err := l.StartAgentCommissionRebateWorkflow(tz); err != nil {
			logx.Severef("add commission workflows error: %v", err)
			panic(err)
		}
	}
}

func BalanceResetTask(ctx *svc.ServiceContext) {
	l := balanceReset.NewBalanceResetLogic(ctx)
	// 开启重置用户信用余额
	if err := l.StartResetBalanceTask(ctx); err != nil {
		logx.Severef("StartResetBalanceTask occur error: %v", err)
		panic(err)
	}
}

func UsersRebateTask(ctx *svc.ServiceContext) {
	l := usersRebate.NewUsersRebateLogic(ctx)
	// 开启重置用户信用余额
	if err := l.StartUsersRebateTask(ctx); err != nil {
		logx.Severef("StartUsersRebateTask occur error: %v", err)
		panic(err)
	}
}

func ClearGuestTask(ctx *svc.ServiceContext) {
	l := clearGuest.NewGuestLogic(ctx)
	if err := l.StartClearGuestWorkflow(); err != nil {
		logx.Severef("StartClearGuestWorkflow occur error: %v", err)
		panic(err)
	}
}

func BankTypeTask(ctx *svc.ServiceContext) {
	l := bankType.NewLogic(ctx)
	for _, tz := range ctx.Timezones {
		if err := l.StartAutoClassifyWorkflow(tz); err != nil {
			logx.Severef("StartAutoClassifyWorkflow occur error: %v", err)
			panic(err)
		}
	}
}

func BalanceSnapshotTask(ctx *svc.ServiceContext) {
	l := balanceSnapshot.NewSnapshotBalanceLogic(ctx)
	// 开启快照用户余额
	if err := l.StartSnapshotBalanceTask(ctx); err != nil {
		logx.Severef("StartSnapshotBalanceTask occur error: %v", err)
		panic(err)
	}
}

func GamesTranslationTask(ctx *svc.ServiceContext) {
	l := games.NewGamesLogic(ctx)
	// 开启快照用户余额
	if err := l.StartGamesTranslationWorkflow(); err != nil {
		logx.Severef("StartSnapshotBalanceTask occur error: %v", err)
		panic(err)
	}
}

func GamesCrowdinDownloadTask(ctx *svc.ServiceContext) {
	l := games.NewGamesLogic(ctx)
	// 开启快照用户余额
	if err := l.StartGamesCrowdinDownloadWorkflow(); err != nil {
		logx.Severef("StartSnapshotBalanceTask occur error: %v", err)
	}
}

func VnCreditBalanceResetTask(ctx *svc.ServiceContext) {
	l := vnCreditBalanceReset.NewVnCreditBalanceResetLogic(ctx)
	// 开启重置用户信用余额
	logx.Info("VnCreditBalanceResetTask start")
	if err := l.StartVnCreditResetBalanceTask(ctx); err != nil {
		logx.Severef("VnCreditBalanceResetTask occur error: %v", err)
		panic(err)
	}
}

func AgentProfileDailyTask(ctx *svc.ServiceContext) {
	l := agentProfile.NewAgentProfileLogic(ctx)
	logx.Info("AgentProfileDailyTask start")
	if err := l.StartAgentProfileDailyWorkflow(ctx); err != nil {
		logx.Severef("AgentProfileDailyTask occur error: %v", err)
		panic(err)
	}
}

func CreateCurrencyRealTimeExchangeRateTask(ctx *svc.ServiceContext) {
	logx.Infof("CreateCurrencyRealTimeExchangeRateTask start go")
	l := currencyCron.NewCreateCurrencyRealTimeExchangeRateLogic(ctx)
	if err := l.StartCreateCurrencyRealTimeExchangeRateTask(ctx); err != nil {
		logx.Severef("CreateCurrencyRealTimeExchangeRateTask occur error: %v", err)
		panic(err)
	}
	logx.Infof("CreateCurrencyRealTimeExchangeRateTask end")
}

// GamesTemporalTask 启动游戏Temporal工作流任务
func GamesTemporalTask(ctx *svc.ServiceContext) {
	// 启动所有游戏相关的Temporal定时任务
	games.StartGamesTemporalTasks(ctx)
}

func GamesOutBoxTask(ctx *svc.ServiceContext) {
	l := games.NewOutBoxLogic(ctx)
	// 启动games kafka定时任务
	if err := l.StartOutBoxWorkflow(); err != nil {
		logx.Severef("StartSnapshotBalanceTask occur error: %v", err)
	}
}

func InfiniteAgentRebateTask(ctx *svc.ServiceContext) {
	l := infiniteAgentRebate.NewInfiniteAgentRebateLogic(ctx)
	if err := l.StartInfiniteAgentRebateWorkflow(ctx); err != nil {
		logx.Severef("InfiniteAgentRebateTask occur error: %v", err)
		panic(err)
	}
}

// PrizeExplosionTask 启动爆奖功能定时任务
func PrizeExplosionTask(ctx *svc.ServiceContext) {
	logx.Info("PrizeExplosionTask start")
	prizeExplosion.StartPrizeExplosionTasks(ctx)
}

func UpdateDepositOrdersTask(ctx *svc.ServiceContext) {
	l := cashflowCron.NewUpdateDepositOrdersLogic(ctx)
	if err := l.StartUpdateDepositOrdersTask(ctx); err != nil {
		logx.Severef("updateDepositOrdersTask occur error: %v", err)
		panic(err)
	}
}

func GetCurrencyExchangeRateAutoTask(ctx *svc.ServiceContext) {
	l := currencyExchangeRateAuto.NewCurrencyExchangeRateAutoLogic(ctx)
	if err := l.StartCurrencyExchangeRateAutoTask(ctx); err != nil {
		logx.Severef("GetCurrencyExchangeRateAutoTask occur error: %v", err)
		panic(err)
	}
}

func BroadcastUserOnlineTask(ctx *svc.ServiceContext) {
	logx.Infof("BroadcastUserOnlineTask start")
	l := userEvent.NewUserEventLogic(ctx)
	if err := l.StartBroadcastUserOnlineWorkflow(ctx); err != nil {
		logx.Severef("BroadcastUserOnlineTask occur error: %v", err)
		panic(err)
	}

	logx.Infof("BroadcastUserOnlineTask end")
}
