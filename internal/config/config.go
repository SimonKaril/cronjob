package config

import "github.com/zeromicro/go-zero/zrpc"

type Config struct {
	zrpc.RpcServerConf
	Kafka struct {
		Address []string
	}
	UserRpc      zrpc.RpcClientConf
	GamesRpc     zrpc.RpcClientConf
	UserGroupRpc zrpc.RpcClientConf
	CashFlowRpc  zrpc.RpcClientConf
	CurrencyRpc  zrpc.RpcClientConf
}
