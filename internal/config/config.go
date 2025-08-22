package config

import (
	"git.168tzi.com/cash/common/database/gorm"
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
}

type Config struct {
	zrpc.RpcServerConf
	Service         string
	MysqlConfig     gorm.MysqlConfig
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
