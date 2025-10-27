package config

import (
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

	VnCreditBalanceResetCheckIntervalForTesting string
	VnCreditBalanceResetCheckInterval           string
	VnCreditCompanyTimeZoneHourClock            int
}

type Config struct {
	zrpc.RpcServerConf
	Service         string
	CronjobInterval CronjobInterval
	Kafka           struct {
		Address []string
	}
	UsersRpc     zrpc.RpcClientConf
	GamesRpc     zrpc.RpcClientConf
	SystemRpc    zrpc.RpcClientConf
	UserGroupRpc zrpc.RpcClientConf
	CashFlowRpc  zrpc.RpcClientConf
	CurrencyRpc  zrpc.RpcClientConf
	FinanceRpc   zrpc.RpcClientConf
	Temporal     struct {
		Host      string
		Namespace string
	}
}
