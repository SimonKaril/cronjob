package svc

import (
	"git.168tzi.com/cash/common/mq/kafka"
	"git.168tzi.com/cash/common/plugin/mq/broker"
	"git.168tzi.com/cash/cronjob/base"
	"git.168tzi.com/cash/cronjob/internal/config"
	"github.com/zeromicro/go-zero/core/logx"
	"go.temporal.io/sdk/client"
)

type ServiceContext struct {
	Config      config.Config
	RpcCli      RpcClient
	Kafka       broker.Broker
	TemporalCli client.Client
}

func NewServiceContext(c config.Config) *ServiceContext {

	bk, err := kafka.NewKafkaBroker(c.Kafka.Address, kafka.PttRandom, kafka.CnmNewest)
	if err != nil {
		logx.Severef("init kafka broker err (%+v)", err)
		panic(0)
	}

	temporalCli, err := client.Dial(client.Options{
		HostPort:  c.Temporal.Host,
		Namespace: c.Temporal.Namespace,
	})

	if err != nil {
		logx.Severef("init temporal client err (%+v)", err)
		panic(0)
	}

	if c.Service == "" {
		c.Service = string(base.FormalService)
	}

	return &ServiceContext{
		Config:      c,
		Kafka:       bk,
		RpcCli:      newRpcClient(c),
		TemporalCli: temporalCli,
	}
}
