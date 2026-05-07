package svc

import (
	"context"

	"git.168tzi.com/cash/common/idMaker"
	"git.168tzi.com/cash/common/mq/kafka"
	"git.168tzi.com/cash/common/plugin/mq/broker"
	"git.168tzi.com/cash/common/protocol/system"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/common/trace"
	"git.168tzi.com/cash/cronjob/base"
	"git.168tzi.com/cash/cronjob/internal/config"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/stores/redis"
	"go.temporal.io/sdk/client"
)

type ServiceContext struct {
	Config      config.Config
	RpcCli      RpcClient
	Kafka       broker.Broker
	Redis       *redis.Redis
	TemporalCli client.Client
	Timezones   []string
}

func NewServiceContext(c config.Config) *ServiceContext {

	bk, err := kafka.NewKafkaBroker(c.Kafka.Address, kafka.PttRandom, kafka.CnmNewest)
	if err != nil {
		logx.Severef("init kafka broker err (%+v)", err)
		panic(0)
	}

	// 初始化Redis客户端
	redisCli, err := redis.NewRedis(c.RedisConf)
	if err != nil {
		logx.Severef("init redis client err (%+v)", err)
		panic(0)
	}

	// 测试Redis连接
	if !redisCli.Ping() {
		logx.Severef("redis ping failed")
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

	rpcCli := newRpcClient(c)
	// 获取时区
	var timezones []string
	timezonesResp, err := rpcCli.SystemRpcClient().ListTimezoneInfo(trace.NewContextWithTrace(context.Background()), &system.ListTimezoneInfoRequest{})
	if err != nil || timezonesResp.BaseResp.Code != svcErr.Success {
		logx.Severef("MemberVipTask ListTimezoneInfo error!  err(%+v)", err)
		panic(err)
	}

	if len(timezonesResp.ListTimezoneInfo) > 0 {
		for _, timezone := range timezonesResp.ListTimezoneInfo {
			timezones = append(timezones, timezone.Timezone)
		}
	}

	if c.Service == "" {
		c.Service = string(base.FormalService)
	}

	machineID, err := redisCli.Incr(idMaker.MachineIDRedisKey)
	if err != nil {
		panic(err)
	}
	err = idMaker.InitSnowflake(machineID % 1024)
	if err != nil {
		panic(err)
	}

	return &ServiceContext{
		Config:      c,
		Kafka:       bk,
		Redis:       redisCli,
		RpcCli:      rpcCli,
		TemporalCli: temporalCli,
		Timezones:   timezones,
	}
}
