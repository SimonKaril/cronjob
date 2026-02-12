package main

import (
	"flag"
	"os"
	"os/signal"
	"syscall"

	"git.168tzi.com/cash/cronjob/base"
	"git.168tzi.com/cash/cronjob/internal/config"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"git.168tzi.com/cash/cronjob/internal/workflows"
	"github.com/zeromicro/go-zero/core/conf"
	"github.com/zeromicro/go-zero/core/logx"
)

var configFile = flag.String("f", "etc/cronjob.yaml", "the config file")

func main() {
	flag.Parse()

	var c config.Config
	conf.MustLoad(*configFile, &c)
	ctx := svc.NewServiceContext(c)
	logx.DisableStat()
	// 启动定时任务
	start(ctx)
	// 阻塞主线程，等待系统信号
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, os.Interrupt, os.Kill, syscall.SIGTERM, syscall.SIGQUIT, syscall.SIGHUP)
	<-quit
	logx.Info("cronjob service is stopping...")
	// 这里可以添加清理资源的逻辑
	logx.Info("cronjob service stopped")
}

func start(ctx *svc.ServiceContext) {
	// 启动worker
	workflows.NewWorkers(ctx)
	if ctx.Config.Service == string(base.FormalService) {
		// 会员vip相关任务
		workflows.MemberVipTask(ctx)
		// 根据公司的时区重置信用模式的会员的余额
		workflows.BalanceResetTask(ctx)
		// 代理返佣定时任务
		workflows.AgentTask(ctx)
		// 关于用户订单退水汇总与发放
		workflows.UsersRebateTask(ctx)
		// 银行类型自动分类
		workflows.BankTypeTask(ctx)
		// 根据公司的时区快照会员的余额
		workflows.BalanceSnapshotTask(ctx)
		// 游戏投注额内容多语言翻译
		workflows.GamesTranslationTask(ctx)
		// 游戏任务（使用Temporal工作流）
		workflows.GamesTemporalTask(ctx)
		// 更新crowdin
		workflows.GamesCrowdinDownloadTask(ctx)
		// 启用games kafka定时任务
		workflows.GamesOutBoxTask(ctx)
		// 根据公司时区重置越南信用模式会员余额
		workflows.VnCreditBalanceResetTask(ctx)

		// 代理利润每日数据统计
		workflows.AgentProfileDailyTask(ctx)
		//
		workflows.CreateCurrencyRealTimeExchangeRateTask(ctx)

		// 无限代理返佣定时任务
		workflows.InfiniteAgentRebateTask(ctx)
		// 存款订单状态更新
		workflows.UpdateDepositOrdersTask(ctx)
		//汇率
		workflows.GetCurrencyExchangeRateAutoTask(ctx)

		// 会员在线人数广播
		workflows.BroadcastUserOnlineTask(ctx)
		// 爆奖功能定时任务
		workflows.PrizeExplosionTask(ctx)
	}
	if ctx.Config.Service == string(base.GuestService) {
		// 清理过期游客数据
		workflows.ClearGuestTask(ctx)
	}
	// 其他任务可继续添加task
	logx.Infof("cronjob started successfully")
}
