package svc

import (
	"git.168tzi.com/cash/common/database/gorm"
	"git.168tzi.com/cash/common/mq/kafka"
	"git.168tzi.com/cash/common/plugin/mq/broker"
	"git.168tzi.com/cash/cronjob/dao/db"
	"git.168tzi.com/cash/cronjob/internal/config"
	"github.com/zeromicro/go-zero/core/logx"
	"go.temporal.io/sdk/client"
)

type DBOperator struct {
	VipLevelChangeRecordDao db.VipLevelChangeRecordDao
	RebateRecordDao         db.RebateRecordDao
}

type ServiceContext struct {
	Config      config.Config
	RpcCli      RpcClient
	Kafka       broker.Broker
	DBOperator  *DBOperator
	TemporalCli client.Client
}

func NewServiceContext(c config.Config) *ServiceContext {

	bk, err := kafka.NewKafkaBroker(c.Kafka.Address, kafka.PttRandom, kafka.CnmNewest)
	if err != nil {
		logx.Severef("init kafka broker err (%+v)", err)
		panic(0)
	}

	_conn, err := gorm.Connect(&c.MysqlConfig)
	if err != nil {
		logx.Errorf("db connection err(%+v)", err)
		panic(0)
	}
	sqlDB, err := _conn.DB()
	if err != nil {
		logx.Errorf("db connection err(%+v)", err)
		panic(0)
	}
	if sqlDB.Ping() != nil {
		logx.Errorf("db ping err(%+v)", err)
	}
	conn := *_conn
	dbOpr := &DBOperator{
		VipLevelChangeRecordDao: db.NewVipMemberOpr(conn),
		RebateRecordDao:         db.NewRebateRecordOperator(conn),
	}

	temporalCli, err := client.Dial(client.Options{
		HostPort:  c.Temporal.Host,
		Namespace: c.Temporal.Namespace,
	})

	return &ServiceContext{
		Config:      c,
		Kafka:       bk,
		RpcCli:      newRpcClient(c),
		DBOperator:  dbOpr,
		TemporalCli: temporalCli,
	}
}
