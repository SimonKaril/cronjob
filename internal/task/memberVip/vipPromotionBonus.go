package memberVip

import (
	"context"
	"git.168tzi.com/cash/common/trace"
	"git.168tzi.com/cash/cronjob/internal/svc"
)

func VipPromotionBonus(ctx *svc.ServiceContext) {
	// Add your logic here
	_ = trace.RecreateTraceContext(context.Background(), trace.Params{})
}
