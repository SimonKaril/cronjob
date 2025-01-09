package config

import "github.com/zeromicro/go-zero/zrpc"

type Config struct {
	Kafka struct {
		Address []string
	}
	UserRpc      zrpc.RpcClientConf
	GamesRpc     zrpc.RpcClientConf
	UserGroupRpc zrpc.RpcClientConf
	CashFlowRpc  zrpc.RpcClientConf
}
