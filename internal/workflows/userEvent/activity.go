package userEvent

import (
	"context"
	"errors"
	"io"

	"git.168tzi.com/cash/common/protocol/reports"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"github.com/zeromicro/go-zero/core/logx"
)

// ListCompaniesActivity 按时区过滤公司列表
func (l *UserEventLogic) ListCompaniesActivity(ctx context.Context) ([]int64, error) {
	logx.WithContext(l.ctx).Infof("ListCompaniesActivity start")
	defer logx.WithContext(l.ctx).Infof("ListCompaniesActivity end")
	resp, err := l.svcCtx.RpcCli.UserRpcClient().GetOnlineCompanyIds(l.ctx, &users.GetOnlineCompanyIdsRequest{})
	if err != nil {
		return nil, err
	}
	if resp.BaseResp.Code != svcErr.Success {
		return nil, errors.New(resp.BaseResp.Message)
	}
	return resp.CompanyIds, nil
}

func (l *UserEventLogic) GetUserOnlineUserActivity(ctx context.Context, userId int64) (map[int64]*users.OnlineUserInfo, error) {
	logx.WithContext(l.ctx).Infof("GetUserOnlineUserActivity start for userId(%d)", userId)
	defer logx.WithContext(l.ctx).Infof("GetUserOnlineUserActivity end for userId(%d)", userId)

	stream, err := l.svcCtx.RpcCli.UserRpcClient().StreamOnlineUsers(l.ctx, &users.StreamOnlineUsersRequest{UserId: userId})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("StreamOnlineUsers failed: %v", err)
		return nil, err
	}

	usersInfoMap := make(map[int64]*users.OnlineUserInfo, 0)
	for {
		resp, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}

		for _, item := range resp.UsersInfo {
			usersInfoMap[item.UserId] = item
		}
	}

	return usersInfoMap, nil
}

func (l *UserEventLogic) GetMemberCountActivity(ctx context.Context, userIds []int64) (map[int64]int64, error) {
	logx.WithContext(l.ctx).Infof("GetMemberCount start for %d users", len(userIds))
	defer logx.WithContext(l.ctx).Infof("GetMemberCount end for %d users", len(userIds))

	resp, err := l.svcCtx.RpcCli.UserRpcClient().GetMemberCount(l.ctx, &users.GetMemberCountRequest{UserId: userIds})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("GetMemberCount failed: %v", err)
		return nil, err
	}
	if resp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("GetMemberCount failed: %v", resp.BaseResp.Message)
		return nil, errors.New(resp.BaseResp.Message)
	}

	return resp.CountMap, nil
}

func (l *UserEventLogic) GetDescendantIdsActivity(ctx context.Context, userId int64) ([]int64, error) {
	logx.WithContext(l.ctx).Infof("GetDescendantIds start for userId(%d)", userId)
	defer logx.WithContext(l.ctx).Infof("GetDescendantIds end for userId(%d)", userId)

	resp, err := l.svcCtx.RpcCli.UserRpcClient().GetDescendantIds(l.ctx, &users.GetDescendantIdsRequest{UserId: userId})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("GetDescendantIds failed: %v", err)
		return nil, err
	}
	if resp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("GetDescendantIds failed: %v", resp.BaseResp.Message)
		return nil, errors.New(resp.BaseResp.Message)
	}

	return resp.DescendantIds, nil
}

func (l *UserEventLogic) GetRealtimeOnlineUserCountActivity(ctx context.Context, companyId, agentId int64) ([]*reports.RealtimeOnlineUserCountInfo, error) {
	logx.WithContext(l.ctx).Infof("GetRealtimeOnlineUserCount start for companyId(%d), agentId(%d)", companyId, agentId)
	defer logx.WithContext(l.ctx).Infof("GetRealtimeOnlineUserCount end for companyId(%d), agentId(%d)", companyId, agentId)

	resp, err := l.svcCtx.RpcCli.ReportRpcClient().GetRealtimeOnlineUserCount(ctx, &reports.GetRealtimeOnlineUserCountRequest{CompanyId: companyId, AgentId: agentId})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("GetRealtimeOnlineUserCount failed: %v", err)
		return nil, err
	}
	if resp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("GetRealtimeOnlineUserCount failed: %v", resp.BaseResp.Message)
		return nil, errors.New(resp.BaseResp.Message)
	}

	return resp.List, nil
}

func (l *UserEventLogic) PublishDataToMqActivity(bytes []byte) error {
	logx.WithContext(l.ctx).Infof("PublishDataToMqActivity msg(%s)", string(bytes))
	// return PublishDataToMq(l.svcCtx.Kafka, bytes)
	return nil
}
