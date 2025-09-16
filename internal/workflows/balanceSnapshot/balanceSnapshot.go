package balanceSnapshot

import (
	"context"
	"git.168tzi.com/cash/common/trace"
	"git.168tzi.com/cash/cronjob/internal/svc"
)

type SnapshotBalanceLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewSnapshotBalanceLogic(svcCtx *svc.ServiceContext) *SnapshotBalanceLogic {
	return &SnapshotBalanceLogic{
		ctx:    trace.RecreateTraceContext(context.Background(), trace.Params{}),
		svcCtx: svcCtx,
	}
}
