package svc

import (
	"sync"

	"git.168tzi.com/cash/common/database/gorm"
	"git.168tzi.com/cash/common/mq/kafka"
	"git.168tzi.com/cash/common/plugin/mq/broker"
	"git.168tzi.com/cash/cronjob/dao/db"
	"git.168tzi.com/cash/cronjob/internal/config"
	"github.com/zeromicro/go-zero/core/logx"
)

type DBOperator struct {
	VipLevelChangeRecordDao db.VipLevelChangeRecordDao
}

type ServiceContext struct {
	Config     config.Config
	RpcCli     RpcClient
	Kafka      broker.Broker
	DBOperator *DBOperator
}

func NewServiceContext(c config.Config) *ServiceContext {

	bk, err := kafka.NewKafkaBroker(c.Kafka.Address, kafka.PttRandom, kafka.CnmNewest)
	if err != nil {
		logx.Infof("kafka address: %v", c.Kafka.Address)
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
	}

	return &ServiceContext{
		Config: c,
		Kafka:  bk,
		RpcCli: RpcClient{
			userCfg: c.UsersRpc,
			userMtx: new(sync.Mutex),
			userCli: nil,

			userGroupCfg: c.UserGroupRpc,
			userGroupMtx: new(sync.Mutex),
			userGroupCli: nil,

			gamesCfg: c.GamesRpc,
			gamesMtx: new(sync.Mutex),
			gamesCli: nil,

			cashFlowCfg: c.CashFlowRpc,
			cashFlowMtx: new(sync.Mutex),
			cashFlowCli: nil,

			currencyCfg: c.CurrencyRpc,
			currencyMtx: new(sync.Mutex),
			currencyCli: nil,
		},
		DBOperator: dbOpr,
	}
}
