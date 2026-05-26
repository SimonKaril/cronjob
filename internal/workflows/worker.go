package workflows

import (
	"time"

	"git.168tzi.com/cash/cronjob/internal/workflows/cashflowCron"
	"git.168tzi.com/cash/cronjob/internal/workflows/currencyExchangeRateAuto"

	"git.168tzi.com/cash/cronjob/internal/workflows/currencyCron"
	"git.168tzi.com/cash/cronjob/internal/workflows/userEvent"

	"git.168tzi.com/cash/common/constant"
	"git.168tzi.com/cash/cronjob/base"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"git.168tzi.com/cash/cronjob/internal/workflows/agent"
	"git.168tzi.com/cash/cronjob/internal/workflows/agentProfile"
	"git.168tzi.com/cash/cronjob/internal/workflows/balanceReset"
	"git.168tzi.com/cash/cronjob/internal/workflows/balanceSnapshot"
	"git.168tzi.com/cash/cronjob/internal/workflows/bankType"
	"git.168tzi.com/cash/cronjob/internal/workflows/clearGuest"
	"git.168tzi.com/cash/cronjob/internal/workflows/games"
	"git.168tzi.com/cash/cronjob/internal/workflows/infiniteAgentRebate"
	"git.168tzi.com/cash/cronjob/internal/workflows/memberVip"
	"git.168tzi.com/cash/cronjob/internal/workflows/prizeExplosion"
	"git.168tzi.com/cash/cronjob/internal/workflows/usersRebate"
	"git.168tzi.com/cash/cronjob/internal/workflows/vnCreditBalanceReset"
	"github.com/zeromicro/go-zero/core/logx"
	"go.temporal.io/sdk/worker"
)

func NewWorkers(ctx *svc.ServiceContext) {
	workers := make([]worker.Worker, 0)
	// 注册工作流及活动

	vipLogic := memberVip.NewVipLogic(ctx)
	// 会员晋级保级降级任务
	levelChangeWorker := worker.New(ctx.TemporalCli, memberVip.VipLevelChangeWorkflowQueue, worker.Options{})
	levelChangeWorker.RegisterWorkflow(vipLogic.VipLevelChange)
	levelChangeWorker.RegisterWorkflow(vipLogic.SingleCompanyVipLevelChange)
	levelChangeWorker.RegisterWorkflow(vipLogic.ProcessVipMemberBatch)

	levelChangeWorker.RegisterActivity(vipLogic.ListCompanyActivity)
	levelChangeWorker.RegisterActivity(vipLogic.ChangeIsVipActivity)
	levelChangeWorker.RegisterActivity(vipLogic.CreateVipRewardActivity)
	levelChangeWorker.RegisterActivity(vipLogic.GetExchangeRateActivity)
	levelChangeWorker.RegisterActivity(vipLogic.ListVipConfigActivity)
	levelChangeWorker.RegisterActivity(vipLogic.SaveVipMemberActivity)
	levelChangeWorker.RegisterActivity(vipLogic.LevelRetentionActivity)
	levelChangeWorker.RegisterActivity(vipLogic.LevelPromotionActivity)
	levelChangeWorker.RegisterActivity(vipLogic.FetchVipMemberBatchActivity)

	// 晋级彩金派发任务
	promotionBonusWorker := worker.New(ctx.TemporalCli, memberVip.VipPromotionBonusWorkflowQueue, worker.Options{})
	promotionBonusWorker.RegisterWorkflow(vipLogic.VipPromotionBonus)
	promotionBonusWorker.RegisterActivity(vipLogic.ListCompanyActivity)
	promotionBonusWorker.RegisterActivity(vipLogic.ListVipReward)

	singleBonusWorker := worker.New(ctx.TemporalCli, memberVip.SingleCompanyPromotionBonusWorkflowQueue, worker.Options{})
	singleBonusWorker.RegisterWorkflow(vipLogic.SingleCompanyPromotionBonus)
	singleBonusWorker.RegisterActivity(vipLogic.ListRate)
	singleBonusWorker.RegisterActivity(vipLogic.GetUserLastDepositCurrency)
	singleBonusWorker.RegisterActivity(vipLogic.BonusDistribution)
	singleBonusWorker.RegisterActivity(vipLogic.BonusRollback)

	// 返现派发任务
	cashbackDistributionWorker := worker.New(ctx.TemporalCli, memberVip.VipCashbackDistributionWorkflowQueue, worker.Options{})
	cashbackDistributionWorker.RegisterWorkflow(vipLogic.CashbackDistribution)
	cashbackDistributionWorker.RegisterActivity(vipLogic.ListCompanyActivity)
	cashbackDistributionWorker.RegisterActivity(vipLogic.GroupCashbackRecord)

	singleCashbackWorker := worker.New(ctx.TemporalCli, memberVip.SingleCompanyCashbackDistributionWorkflowQueue, worker.Options{})
	singleCashbackWorker.RegisterWorkflow(vipLogic.SingleCompanyCashbackDistribution)
	singleCashbackWorker.RegisterActivity(vipLogic.ListRate)
	singleCashbackWorker.RegisterActivity(vipLogic.GetUserLastDepositCurrency)
	singleCashbackWorker.RegisterActivity(vipLogic.MemberCashbackDistribution)
	singleCashbackWorker.RegisterActivity(vipLogic.CashbackRollback)
	singleCashbackWorker.RegisterActivity(vipLogic.ListCashbackRecord)

	// 信用余额重置工作流程注册
	balanceResetLogic := balanceReset.NewBalanceResetLogic(ctx)
	balanceResetWorker := worker.New(ctx.TemporalCli, balanceReset.BalanceResetWorkflowQueue, worker.Options{})
	balanceResetWorker.RegisterWorkflow(balanceResetLogic.ResetBalanceWorkflow)
	balanceResetWorker.RegisterWorkflow(balanceResetLogic.ResetBalanceChildWorkflowForCompany)
	balanceResetWorker.RegisterActivity(balanceResetLogic.ListCreditCompanyElementInfoActivity)
	balanceResetWorker.RegisterActivity(balanceResetLogic.ListCreditMemberIdsByCompanyActivity)
	balanceResetWorker.RegisterActivity(balanceResetLogic.ResetMemberWalletBalanceActivity)

	// 用户会员退水计算与发放
	usersRebateLogic := usersRebate.NewUsersRebateLogic(ctx)
	usersRebateWorker := worker.New(ctx.TemporalCli, usersRebate.UsersRebateWorkflowQueue, worker.Options{})
	usersRebateWorker.RegisterWorkflow(usersRebateLogic.UsersRebateWorkflow)
	usersRebateWorker.RegisterWorkflow(usersRebateLogic.UsersRebateChildWorkflowForCompany)
	usersRebateWorker.RegisterActivity(usersRebateLogic.ListUserRebateRecordForCompanyActivity)
	usersRebateWorker.RegisterActivity(usersRebateLogic.ListCompanyElementInfoActivity)
	usersRebateWorker.RegisterActivity(usersRebateLogic.ExecuteUserRebateDailyActivity)
	usersRebateWorker.RegisterActivity(usersRebateLogic.UpdateUserRebateRecordDailyActivity)

	// 越南信用余额重置功能
	vnCreditResetBalanceLogic := vnCreditBalanceReset.NewVnCreditBalanceResetLogic(ctx)
	vnCreditResetWorker := worker.New(ctx.TemporalCli, vnCreditBalanceReset.VnCreditBalanceResetWorkflowQueue, worker.Options{})
	vnCreditResetWorker.RegisterWorkflow(vnCreditResetBalanceLogic.VnCreditResetBalanceWorkflow)
	vnCreditResetWorker.RegisterWorkflow(vnCreditResetBalanceLogic.VnCreditResetBalanceChildWorkflowForCompany)
	vnCreditResetWorker.RegisterActivity(vnCreditResetBalanceLogic.ListVnCreditCompanyElementInfoActivity)
	vnCreditResetWorker.RegisterActivity(vnCreditResetBalanceLogic.ListVnCreditCreditMemberIdsByCompanyActivity)
	vnCreditResetWorker.RegisterActivity(vnCreditResetBalanceLogic.ResetVnCreditMemberWalletBalanceActivity)

	// 代理返佣
	agentLogic := agent.NewAgentCommission(ctx)
	agentWorker := worker.New(ctx.TemporalCli, agent.AgentCommissionRebateWorkflowQueue, worker.Options{})
	agentWorker.RegisterWorkflow(agentLogic.AgentCommissionRebate)
	agentWorker.RegisterWorkflow(agentLogic.CompanyCommissionRebateProductHandler)
	agentWorker.RegisterWorkflow(agentLogic.AgentCommissionRebateProductHandler)
	agentWorker.RegisterActivity(agentLogic.FetchAgentCommissionReportPushInfo)
	agentWorker.RegisterActivity(agentLogic.FetchAgentLevelsCommissionRebateSetting)
	agentWorker.RegisterActivity(agentLogic.FetchAgentCommissionRebateSetting)
	agentWorker.RegisterActivity(agentLogic.FetchUserInfoByUserId)
	agentWorker.RegisterActivity(agentLogic.GenerateAgentCommissionRebatesInfo)
	agentWorker.RegisterActivity(agentLogic.GetCurrenciesActivity)
	agentWorker.RegisterActivity(agentLogic.GetExchengeRatesActivity)
	agentWorker.RegisterActivity(agentLogic.GetUserInfosByCompanyIdActivity)
	agentWorker.RegisterActivity(agentLogic.CheckCommissionDetailsActivity)
	agentWorker.RegisterActivity(agentLogic.GenerateRebateModelActivity)

	// 清理过期游客数据
	clearGuestLogic := clearGuest.NewGuestLogic(ctx)
	clearGuestWorker := worker.New(ctx.TemporalCli, clearGuest.ClearGuestWorkflowQueue, worker.Options{})
	clearGuestWorker.RegisterWorkflow(clearGuestLogic.ClearGuestWorkflow)
	clearGuestWorker.RegisterActivity(clearGuestLogic.DeleteGuestUsers)
	clearGuestWorker.RegisterActivity(clearGuestLogic.DeleteGuestWallets)
	clearGuestWorker.RegisterActivity(clearGuestLogic.DeleteGuestBetDetail)

	// 其他任务可继续添加

	// 代理利润每日数据统计
	agentProfileDailyLogic := agentProfile.NewAgentProfileLogic(ctx)
	agentProfileDailyWorker := worker.New(ctx.TemporalCli, agentProfile.AgentProfileDailyWorkflowQueue, worker.Options{})
	agentProfileDailyWorker.RegisterWorkflow(agentProfileDailyLogic.AgentProfileDaily)
	agentProfileDailyWorker.RegisterWorkflow(agentProfileDailyLogic.AgentProfileDailyProductHandler)
	agentProfileDailyWorker.RegisterActivity(agentProfileDailyLogic.GenDailyAgentProfileDetailActivity)

	// 无限代返利
	infiniteAgentRebateLogic := infiniteAgentRebate.NewInfiniteAgentRebateLogic(ctx)
	infiniteAgentRebateWorker := worker.New(ctx.TemporalCli, infiniteAgentRebate.InfiniteAgentRebateWorkflowQueue, worker.Options{})
	infiniteAgentRebateWorker.RegisterWorkflow(infiniteAgentRebateLogic.InfiniteAgentRebate)
	infiniteAgentRebateWorker.RegisterWorkflow(infiniteAgentRebateLogic.InfiniteAgentRebateHandler)

	bankTypeLogic := bankType.NewLogic(ctx)
	bankTypeWorker := worker.New(ctx.TemporalCli, bankType.AutoClassifyWorkflowQueue, worker.Options{})

	bankTypeWorker.RegisterWorkflow(bankTypeLogic.AutoClassifyWorkflow)
	bankTypeWorker.RegisterWorkflow(bankTypeLogic.AgentAutoClassifyChild)
	bankTypeWorker.RegisterWorkflow(bankTypeLogic.MemberAutoClassifyChild)

	bankTypeWorker.RegisterActivity(bankTypeLogic.ListCompaniesActivity)
	bankTypeWorker.RegisterActivity(bankTypeLogic.ListMemberBankTypePageActivity)
	bankTypeWorker.RegisterActivity(bankTypeLogic.ListAgentBankTypePageActivity)
	bankTypeWorker.RegisterActivity(bankTypeLogic.ListMemberAutoMapsActivity)
	bankTypeWorker.RegisterActivity(bankTypeLogic.ListAgentAutoMapsActivity)
	bankTypeWorker.RegisterActivity(bankTypeLogic.ListMemberAutoStrategiesActivity)
	bankTypeWorker.RegisterActivity(bankTypeLogic.ListAgentAutoStrategiesActivity)
	bankTypeWorker.RegisterActivity(bankTypeLogic.ClassifyAndPersistAgentActivity)
	bankTypeWorker.RegisterActivity(bankTypeLogic.ClassifyAndPersistMemberActivity)

	// 用户余额快照
	balanceSnapshotLogic := balanceSnapshot.NewSnapshotBalanceLogic(ctx)
	balanceSnapshotWorker := worker.New(ctx.TemporalCli, balanceSnapshot.BalanceSnapshotWorkflowQueue, worker.Options{})
	balanceSnapshotWorker.RegisterWorkflow(balanceSnapshotLogic.SnapshotBalanceWorkflow)
	balanceSnapshotWorker.RegisterWorkflow(balanceSnapshotLogic.SnapshotUserWalletsWorkflowForCompany)
	balanceSnapshotWorker.RegisterActivity(balanceSnapshotLogic.ListAllCompanyElementInfoActivity)
	balanceSnapshotWorker.RegisterActivity(balanceSnapshotLogic.ListMemberIdsByCompanyIdActivity)
	balanceSnapshotWorker.RegisterActivity(balanceSnapshotLogic.SnapshotUserWalletsActivity)

	// 银行类型调动
	bankTypeTransferJobWorker := worker.New(ctx.TemporalCli, constant.BanktypeTransferFilterJobWorklfowQueue, worker.Options{StickyScheduleToStartTimeout: 10 * time.Minute})
	bankTypeTransferJobWorker.RegisterWorkflow(bankTypeLogic.ExecuteTransferFilterJobWorkflow)
	bankTypeTransferJobWorker.RegisterWorkflow(bankTypeLogic.ExcuteMemberFilterWorkflowChild)
	bankTypeTransferJobWorker.RegisterWorkflow(bankTypeLogic.ExcuteAgentFilterWorkflowChild)
	bankTypeTransferJobWorker.RegisterActivity(bankTypeLogic.ExecuteBankTypeTransferActivity)
	bankTypeTransferJobWorker.RegisterActivity(bankTypeLogic.CheckTransferJobStatusActivity)
	bankTypeTransferJobWorker.RegisterActivity(bankTypeLogic.FilterMemberByBaseActivity)
	bankTypeTransferJobWorker.RegisterActivity(bankTypeLogic.FilterAgentByBaseActivity)
	bankTypeTransferJobWorker.RegisterActivity(bankTypeLogic.FilterMebmberByRiskLevelActivity)
	bankTypeTransferJobWorker.RegisterActivity(bankTypeLogic.FilterAgentByRiskLevelActivity)
	bankTypeTransferJobWorker.RegisterActivity(bankTypeLogic.FilterMemberBankTypeActivity)
	bankTypeTransferJobWorker.RegisterActivity(bankTypeLogic.FilterAgentBankTypeActivity)
	bankTypeTransferJobWorker.RegisterActivity(bankTypeLogic.GetAgentAndCompanyActivity)
	bankTypeTransferJobWorker.RegisterActivity(bankTypeLogic.GetBalanceAndCashFlowActivity)
	bankTypeTransferJobWorker.RegisterActivity(bankTypeLogic.BatchCreateUserItemActivity)
	bankTypeTransferJobWorker.RegisterActivity(bankTypeLogic.RollbackUserItemActivity)
	bankTypeTransferJobWorker.RegisterActivity(bankTypeLogic.UpdateJobStatusActivity)
	bankTypeTransferExcuteWorker := worker.New(ctx.TemporalCli, constant.BanktypeTransferExcuteWorkflowQueue, worker.Options{})
	bankTypeTransferExcuteWorker.RegisterWorkflow(bankTypeLogic.BankTypeTransferJobWorkflow)
	bankTypeTransferExcuteWorker.RegisterActivity(bankTypeLogic.GetTransferJobActivity)
	bankTypeTransferExcuteWorker.RegisterActivity(bankTypeLogic.SaveMemberBankTypeTransferActivity)
	bankTypeTransferExcuteWorker.RegisterActivity(bankTypeLogic.SaveAgentBankTypeTransferActivity)
	bankTypeTransferExcuteWorker.RegisterActivity(bankTypeLogic.MemberBankTypeTransferExcute)
	bankTypeTransferExcuteWorker.RegisterActivity(bankTypeLogic.AgentBankTypeTransferExcute)

	// 游戏多语言
	gamesLogic := games.NewGamesLogic(ctx)
	gamesTranslationWorker := worker.New(ctx.TemporalCli, games.GamesBetDetailTranslationWorkflowQueue, worker.Options{})
	gamesTranslationWorker.RegisterWorkflow(gamesLogic.GamesTranslation)
	gamesTranslationWorker.RegisterActivity(gamesLogic.GamesBetDetailTranslationActivity)

	// crowdin更新翻译
	gamesTranslationCrowdinWorker := worker.New(ctx.TemporalCli, games.GamesTranslationCrowdinWorkflowQueue, worker.Options{})
	gamesTranslationCrowdinWorker.RegisterWorkflow(gamesLogic.GamesCrowdinDownload)
	gamesTranslationCrowdinWorker.RegisterActivity(gamesLogic.GamesCrowdinDownloadActivity)

	// 币种定时任务
	createCurrency := currencyCron.NewCreateCurrencyRealTimeExchangeRateLogic(ctx)
	createCurrencyWorker := worker.New(ctx.TemporalCli, currencyCron.CreateCurrencyRealTimeExchangeRateWorkflowQueue, worker.Options{})
	createCurrencyWorker.RegisterWorkflow(createCurrency.CreateCurrencyRealTimeExchangeRateWorkflow)

	// 游戏定时任务 Workflow/Activity
	gamesWorkflowLogic := games.NewGamesWorkflowLogic(ctx)

	// 游戏同步Worker
	gamesSyncWorker := worker.New(ctx.TemporalCli, games.GamesSyncWorkflowQueue, worker.Options{})
	gamesSyncWorker.RegisterWorkflow(gamesWorkflowLogic.GamesSyncWorkflow)
	gamesSyncWorker.RegisterActivity(gamesWorkflowLogic.GamesSyncActivity)

	// 游戏投注Worker
	gamesBetWorker := worker.New(ctx.TemporalCli, games.GamesBetWorkflowQueue, worker.Options{})
	gamesBetWorker.RegisterWorkflow(gamesWorkflowLogic.GamesBetWorkflow)
	gamesBetWorker.RegisterActivity(gamesWorkflowLogic.GamesBetActivity)

	// 游戏公司任务Worker
	gamesCompanyTaskWorker := worker.New(ctx.TemporalCli, games.GamesCompanyTaskWorkflowQueue, worker.Options{})
	gamesCompanyTaskWorker.RegisterWorkflow(gamesWorkflowLogic.GamesCompanyTaskWorkflow)
	gamesCompanyTaskWorker.RegisterActivity(gamesWorkflowLogic.GamesCompanyTaskActivity)

	// 余额变更Worker
	balanceChangeWorker := worker.New(ctx.TemporalCli, games.BalanceChangeWorkflowQueue, worker.Options{})
	balanceChangeWorker.RegisterWorkflow(gamesWorkflowLogic.BalanceChangeWorkflow)
	balanceChangeWorker.RegisterActivity(gamesWorkflowLogic.BalanceChangeActivity)

	// 游戏类型名称同步Worker
	gamesTypeNameSyncWorker := worker.New(ctx.TemporalCli, games.GameTypeNameSyncWorkflowQueue, worker.Options{})
	gamesTypeNameSyncWorker.RegisterWorkflow(gamesWorkflowLogic.GameTypeNameSyncWorkflow)
	gamesTypeNameSyncWorker.RegisterActivity(gamesWorkflowLogic.GameTypeNameSyncActivity)

	// 游戏out box定时任务 Workflow/Activity
	gamesOutBoxLogic := games.NewOutBoxLogic(ctx)
	// games kafka 同步Worker
	gamesOutBoxWorker := worker.New(ctx.TemporalCli, games.GamesOurBoxWorkflowQueue, worker.Options{})
	gamesOutBoxWorker.RegisterWorkflow(gamesOutBoxLogic.GamesOutBox)
	gamesOutBoxWorker.RegisterActivity(gamesOutBoxLogic.GamesOutBoxActivity)

	// 币种定时任务
	UpdateDepositOrders := cashflowCron.NewUpdateDepositOrdersLogic(ctx)
	UpdateDepositOrdersWorker := worker.New(ctx.TemporalCli, cashflowCron.UpdateDepositOrdersWorkflowQueue, worker.Options{})
	UpdateDepositOrdersWorker.RegisterWorkflow(UpdateDepositOrders.UpdateDepositOrdersWorkflow)

	currencyExchangeRate := currencyExchangeRateAuto.NewCurrencyExchangeRateAutoLogic(ctx)
	currencyExchangeRateAutoWorker := worker.New(ctx.TemporalCli, currencyExchangeRateAuto.CurrencyExchangeRateAutoWorkflowQueue, worker.Options{})
	currencyExchangeRateAutoWorker.RegisterWorkflow(currencyExchangeRate.CurrencyExchangeRateAutoWorkflow)

	// 会员在线人数广播
	userEventLogic := userEvent.NewUserEventLogic(ctx)
	userEventWorker := worker.New(ctx.TemporalCli, userEvent.BroadcastUserOnlineWorkflowQueue, worker.Options{})
	userEventWorker.RegisterWorkflow(userEventLogic.BroadcastUserOnlineWorkflow)
	userEventWorker.RegisterWorkflow(userEventLogic.BroadcastUserOnlineCountSingleCompany)
	userEventWorker.RegisterActivity(userEventLogic.ListCompaniesActivity)
	userEventWorker.RegisterActivity(userEventLogic.GetUserOnlineUserActivity)
	userEventWorker.RegisterActivity(userEventLogic.GetSubAccountIdsActivity)
	userEventWorker.RegisterActivity(userEventLogic.GetMemberCountActivity)
	userEventWorker.RegisterActivity(userEventLogic.GetDescendantIdsActivity)
	userEventWorker.RegisterActivity(userEventLogic.PublishDataToMqActivity)

	// 爆奖功能Worker
	prizeExplosionLogic := prizeExplosion.NewPrizeExplosionLogic(ctx)

	// 爆奖生成Worker
	prizeExplosionGenerationWorker := worker.New(ctx.TemporalCli, prizeExplosion.PrizeExplosionGenerationWorkflowQueue, worker.Options{})
	prizeExplosionGenerationWorker.RegisterWorkflow(prizeExplosionLogic.PrizeExplosionGenerationWorkflow)
	prizeExplosionGenerationWorker.RegisterActivity(prizeExplosionLogic.PrizeExplosionGenerationActivity)

	// 爆奖清理Worker
	prizeExplosionCleanupWorker := worker.New(ctx.TemporalCli, prizeExplosion.PrizeExplosionCleanupWorkflowQueue, worker.Options{})
	prizeExplosionCleanupWorker.RegisterWorkflow(prizeExplosionLogic.PrizeExplosionCleanupWorkflow)
	prizeExplosionCleanupWorker.RegisterActivity(prizeExplosionLogic.PrizeExplosionCleanupActivity)

	if ctx.Config.Service == string(base.FormalService) {
		workers = append(workers, levelChangeWorker)
		workers = append(workers, promotionBonusWorker)
		workers = append(workers, singleBonusWorker)
		workers = append(workers, cashbackDistributionWorker)
		workers = append(workers, singleCashbackWorker)
		workers = append(workers, balanceResetWorker)
		workers = append(workers, usersRebateWorker)
		workers = append(workers, agentWorker)
		workers = append(workers, bankTypeWorker)
		workers = append(workers, balanceSnapshotWorker)
		workers = append(workers, gamesTranslationWorker)
		workers = append(workers, gamesTranslationCrowdinWorker)
		workers = append(workers, vnCreditResetWorker)
		workers = append(workers, bankTypeTransferJobWorker)
		workers = append(workers, bankTypeTransferExcuteWorker)

		workers = append(workers, agentProfileDailyWorker)
		workers = append(workers, createCurrencyWorker)

		// 游戏定时任务Workers
		workers = append(workers, gamesSyncWorker)
		workers = append(workers, gamesBetWorker)
		workers = append(workers, gamesCompanyTaskWorker)
		workers = append(workers, balanceChangeWorker)
		workers = append(workers, infiniteAgentRebateWorker)
		workers = append(workers, UpdateDepositOrdersWorker)
		workers = append(workers, currencyExchangeRateAutoWorker)
		workers = append(workers, gamesTypeNameSyncWorker)
		workers = append(workers, gamesOutBoxWorker)

		workers = append(workers, userEventWorker)
		// 爆奖功能Workers
		workers = append(workers, prizeExplosionGenerationWorker)
		workers = append(workers, prizeExplosionCleanupWorker)
	}
	if ctx.Config.Service == string(base.GuestService) {
		workers = append(workers, clearGuestWorker)
	}
	// 启动worker
	for _, w := range workers {
		if err := w.Start(); err != nil {
			logx.Severef("start worker error: %v", err)
			panic(err)
		}
	}
}
