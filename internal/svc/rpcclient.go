package svc

import (
	"sync"

	"git.168tzi.com/cash/common/protocol/finance"
	"git.168tzi.com/cash/common/protocol/system"
	"git.168tzi.com/cash/cronjob/internal/config"

	"git.168tzi.com/cash/common/protocol/cashFlow"
	"git.168tzi.com/cash/common/protocol/currency"
	"git.168tzi.com/cash/common/protocol/games"
	"git.168tzi.com/cash/common/protocol/reports"
	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/zrpc"
)

type RpcClient struct {
	userCli zrpc.Client
	userCfg zrpc.RpcClientConf
	userMtx *sync.Mutex

	userGroupCli zrpc.Client
	userGroupCfg zrpc.RpcClientConf
	userGroupMtx *sync.Mutex

	systemCfg zrpc.RpcClientConf
	systemMtx *sync.Mutex
	systemCli zrpc.Client

	gamesCli zrpc.Client
	gamesCfg zrpc.RpcClientConf
	gamesMtx *sync.Mutex

	currencyCli zrpc.Client
	currencyCfg zrpc.RpcClientConf
	currencyMtx *sync.Mutex

	cashFlowCli zrpc.Client
	cashFlowCfg zrpc.RpcClientConf
	cashFlowMtx *sync.Mutex

	financeCli zrpc.Client
	financeCfg zrpc.RpcClientConf
	financeMtx *sync.Mutex

	reportCli zrpc.Client
	reportCfg zrpc.RpcClientConf
	reportMtx *sync.Mutex
}

func newRpcClient(c config.Config) RpcClient {
	return RpcClient{
		userCfg: c.UsersRpc,
		userMtx: new(sync.Mutex),
		userCli: nil,

		userGroupCfg: c.UserGroupRpc,
		userGroupMtx: new(sync.Mutex),
		userGroupCli: nil,

		systemCfg: c.SystemRpc,
		systemMtx: new(sync.Mutex),
		systemCli: nil,

		gamesCfg: c.GamesRpc,
		gamesMtx: new(sync.Mutex),
		gamesCli: nil,

		cashFlowCfg: c.CashFlowRpc,
		cashFlowMtx: new(sync.Mutex),
		cashFlowCli: nil,

		currencyCfg: c.CurrencyRpc,
		currencyMtx: new(sync.Mutex),
		currencyCli: nil,

		financeCfg: c.FinanceRpc,
		financeMtx: new(sync.Mutex),
		financeCli: nil,

		reportCfg: c.ReportRpc,
		reportMtx: new(sync.Mutex),
		reportCli: nil,
	}
}

func (r *RpcClient) UserRpcClient() users.UsersClient {
	r.userMtx.Lock()
	defer r.userMtx.Unlock()
	if r.userCli == nil {
		cli, err := zrpc.NewClient(r.userCfg)
		if err != nil {
			logx.Errorf("init user rpc client err(%+v)", err)
		} else {
			r.userCli = cli
		}
	}
	return users.NewUsersClient(r.userCli.Conn())
}

func (r *RpcClient) MemberVipRpcClient() userGroup.MemberVipClient {
	r.userGroupMtx.Lock()
	defer r.userGroupMtx.Unlock()
	if r.userGroupCli == nil {
		cli, err := zrpc.NewClient(r.userGroupCfg)
		if err != nil {
			logx.Errorf("init userGroup rpc client err(%+v)", err)
		} else {
			r.userGroupCli = cli
		}
	}
	return userGroup.NewMemberVipClient(r.userGroupCli.Conn())
}

func (r *RpcClient) AgentCommissionRpcClient() userGroup.AgentCommissionClient {
	r.userGroupMtx.Lock()
	defer r.userGroupMtx.Unlock()
	if r.userGroupCli == nil {
		cli, err := zrpc.NewClient(r.userGroupCfg)
		if err != nil {
			logx.Errorf("init userGroup rpc client err(%+v)", err)
		} else {
			r.userGroupCli = cli
		}
	}
	return userGroup.NewAgentCommissionClient(r.userGroupCli.Conn())
}

func (r *RpcClient) SystemRpcClient() system.SystemClient {
	r.systemMtx.Lock()
	defer r.systemMtx.Unlock()
	if r.systemCli == nil {
		cli, err := zrpc.NewClient(r.systemCfg)
		if err != nil {
			logx.Errorf("init system rpc client err(%+v)", err)
		} else {
			r.systemCli = cli
		}
	}
	return system.NewSystemClient(r.systemCli.Conn())
}

func (r *RpcClient) GamesRpcClient() games.GamesClient {
	r.gamesMtx.Lock()
	defer r.gamesMtx.Unlock()
	if r.gamesCli == nil {
		cli, err := zrpc.NewClient(r.gamesCfg)
		if err != nil {
			logx.Errorf("init games rpc client err(%+v)", err)
		} else {
			r.gamesCli = cli
		}
	}
	return games.NewGamesClient(r.gamesCli.Conn())
}

func (r *RpcClient) CurrencyRpcClient() currency.CurrencyClient {
	r.currencyMtx.Lock()
	defer r.currencyMtx.Unlock()
	if r.currencyCli == nil {
		cli, err := zrpc.NewClient(r.currencyCfg)
		if err != nil {
			logx.Errorf("init currency rpc client err(%+v)", err)
		} else {
			r.currencyCli = cli
		}
	}
	return currency.NewCurrencyClient(r.currencyCli.Conn())
}

func (r *RpcClient) CashFlowRpcClient() cashFlow.CashFlowClient {
	r.cashFlowMtx.Lock()
	defer r.cashFlowMtx.Unlock()
	if r.cashFlowCli == nil {
		cli, err := zrpc.NewClient(r.cashFlowCfg)
		if err != nil {
			logx.Errorf("init currency rpc client err(%+v)", err)
		} else {
			r.cashFlowCli = cli
		}
	}
	return cashFlow.NewCashFlowClient(r.cashFlowCli.Conn())
}

func (r *RpcClient) FinanceRpcClient() finance.FinanceClient {
	r.financeMtx.Lock()
	defer r.financeMtx.Unlock()
	if r.financeCli == nil {
		cli, err := zrpc.NewClient(r.financeCfg)
		if err != nil {
			logx.Errorf("init finance rpc client err(%+v)", err)
		} else {
			r.financeCli = cli
		}
	}
	return finance.NewFinanceClient(r.financeCli.Conn())
}

func (r *RpcClient) BankTypeRpcClient() userGroup.BankTypeClient {
	r.userGroupMtx.Lock()
	defer r.userGroupMtx.Unlock()
	if r.userGroupCli == nil {
		cli, err := zrpc.NewClient(r.userGroupCfg)
		if err != nil {
			logx.Errorf("init userGroup rpc client err(%+v)", err)
		} else {
			r.userGroupCli = cli
		}
	}
	return userGroup.NewBankTypeClient(r.userGroupCli.Conn())
}

func (r *RpcClient) UserVnCreditRpcClient() users.VnCreditClient {
	r.userMtx.Lock()
	defer r.userMtx.Unlock()
	if r.userCli == nil {
		cli, err := zrpc.NewClient(r.userCfg)
		if err != nil {
			logx.Errorf("init user rpc client err(%+v)", err)
		} else {
			r.userCli = cli
		}
	}
	return users.NewVnCreditClient(r.userCli.Conn())
}

func (r *RpcClient) ReportRpcClient() reports.ReportsClient {
	r.reportMtx.Lock()
	defer r.reportMtx.Unlock()
	if r.reportCli == nil {
		cli, err := zrpc.NewClient(r.reportCfg)
		if err != nil {
			logx.Errorf("init reports rpc client err(%+v)", err)
		} else {
			r.reportCli = cli
		}
	}
	return reports.NewReportsClient(r.reportCli.Conn())
}
