package memberVip

import (
	"context"
	"git.168tzi.com/cash/common/trace"
	"git.168tzi.com/cash/cronjob/internal/svc"
)

type vipLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewVipLogic(svcCtx *svc.ServiceContext) *vipLogic {
	return &vipLogic{
		ctx:    trace.RecreateTraceContext(context.Background(), trace.Params{}),
		svcCtx: svcCtx,
	}
}
