package config

import (
	"git.168tzi.com/cash/common/database/gorm"
	"github.com/zeromicro/go-zero/zrpc"
)

type Config struct {
	zrpc.RpcServerConf
	MysqlConfig gorm.MysqlConfig
	Kafka       struct {
		Address []string
	}
	UsersRpc     zrpc.RpcClientConf
	GamesRpc     zrpc.RpcClientConf
	UserGroupRpc zrpc.RpcClientConf
	CashFlowRpc  zrpc.RpcClientConf
	CurrencyRpc  zrpc.RpcClientConf
}
