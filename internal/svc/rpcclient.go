package svc

import (
	"git.168tzi.com/cash/common/protocol/games"
	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/zrpc"
	"sync"
)

type RpcClient struct {
	userCli zrpc.Client
	userCfg zrpc.RpcClientConf
	userMtx *sync.Mutex

	userGroupCli zrpc.Client
	userGroupCfg zrpc.RpcClientConf
	userGroupMtx *sync.Mutex

	gamesCli zrpc.Client
	gamesCfg zrpc.RpcClientConf
	gamesMtx *sync.Mutex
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
