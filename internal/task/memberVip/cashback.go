package memberVip

import (
	"context"
	"git.168tzi.com/cash/common/trace"
	"git.168tzi.com/cash/cronjob/internal/svc"
)

func CashbackDistribution(ctx *svc.ServiceContext) {
	// add logic here
	_ = trace.RecreateTraceContext(context.Background(), trace.Params{})

}
