package config

import (
	"github.com/zeromicro/go-zero/core/stores/redis"
	"github.com/zeromicro/go-zero/zrpc"
)

type CronjobInterval struct {
	VipLevelChangeInterval              string
	CashbackDistributionInterval        string
	VipPromotionBonusInterval           string
	BalanceResetCheckIntervalForTesting string
	BalanceResetCheckInterval           string
	CompanyTimeZoneHourClock            int
	AgentCommissionInterval             string
	CommissionAccumulationMonths        int
	BatchMemberSize                     int
	CleanupGuestDataInterval            string
	// 用户会员退水
	UsersRebateCheckIntervalForTesting        string
	UsersRebateRelatedLatestInHoursForTesting int
	UsersRebateCheckInterval                  string
	UsersRebateCompanyTimeZoneHourClock       int
	// 会员自动分类
	BankTypeAutoClassifyInterval string

	//会员余额快照
	BalanceSnapshotCheckInterval            string
	BalanceSnapshotCheckIntervalForTesting  string
	BalanceSnapshotCompanyTimeZoneHourClock int
	GamesBetDetailTranslation               string
	GamesTranslationCrowdinWorkflowQueue    string

	VnCreditBalanceResetCheckInterval string
	VnCreditCompanyTimeZoneHourClock  int

	// 代理利润每日数据统计
	AgentProfileDailyInterval string

	// 银行分类并行工单数量最大限制
	BankTypeTransferMaxConcurrent int

	CreateCurrencyRealTimeExchangeRateInterval string

	// 游戏定时任务调度间隔
	GamesSyncInterval        string // 游戏同步任务间隔
	GamesBetInterval         string // 游戏投注任务间隔
	GamesCompanyTaskInterval string // 游戏公司任务间隔
	BalanceChangeInterval    string // 余额变更任务间隔
	GameTypeNameSyncInterval string // 游戏类型名称同步任务间隔
	GamesOurBoxWorkflowQueue string // games kafka同步任务间隔

	// 无限代理返佣
	InfiniteAgentRebateInterval string

	// 爆奖功能定时任务
	PrizeExplosionGenerationInterval string // 爆奖生成任务间隔
	PrizeExplosionCleanupInterval    string // 爆奖清理任务间隔

	UpdateDepositOrdersInterval string

	CurrencyExchangeRateAutoInterval string

	// 会员在线人数广播
	BroadcastUserOnlineInterval string
}

type Config struct {
	zrpc.RpcServerConf
	Service         string
	CronjobInterval CronjobInterval
	Kafka           struct {
		Address []string
	}
	RedisConf    redis.RedisConf
	UsersRpc     zrpc.RpcClientConf
	GamesRpc     zrpc.RpcClientConf
	SystemRpc    zrpc.RpcClientConf
	UserGroupRpc zrpc.RpcClientConf
	CashFlowRpc  zrpc.RpcClientConf
	CurrencyRpc  zrpc.RpcClientConf
	FinanceRpc   zrpc.RpcClientConf
	ReportRpc    zrpc.RpcClientConf
	Temporal     struct {
		Host      string
		Namespace string
	}
}
