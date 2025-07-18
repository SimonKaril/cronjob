package usersRebate

import (
	"context"
	"git.168tzi.com/cash/common/trace"
	"git.168tzi.com/cash/cronjob/internal/svc"
)

type UsersRebateLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewUsersRebateLogic(svcCtx *svc.ServiceContext) *UsersRebateLogic {
	return &UsersRebateLogic{
		ctx:    trace.RecreateTraceContext(context.Background(), trace.Params{}),
		svcCtx: svcCtx,
	}
}
