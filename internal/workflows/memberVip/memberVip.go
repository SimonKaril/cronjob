package memberVip

import (
	"context"
	"time"

	"git.168tzi.com/cash/common/trace"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/service"
	"go.temporal.io/sdk/client"
)

// temporal workflow workflows queue
const (
	VipLevelChangeWorkflowQueue                    = "vip-level-change-workflows-queue"
	VipPromotionBonusWorkflowQueue                 = "vip-promotion-bonus-workflows-queue"
	VipCashbackDistributionWorkflowQueue           = "vip-cashback-distribution-workflows-queue"
	SingleCompanyPromotionBonusWorkflowQueue       = "single-company-promotion-bonus-workflows-queue"
	SingleCompanyCashbackDistributionWorkflowQueue = "single-company-cashback-distribution-workflows-queue"
)

type vipLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	now    int64
}

func NewVipLogic(svcCtx *svc.ServiceContext) *vipLogic {
	return &vipLogic{
		ctx:    trace.NewContextWithTrace(context.Background()),
		svcCtx: svcCtx,
	}
}

func (l *vipLogic) Upsert(options client.ScheduleOptions, id string) error {
	schedule := l.svcCtx.TemporalCli.ScheduleClient().GetHandle(l.ctx, id)
	logx.WithContext(l.ctx).Infof("Update or Creating schedule: %+v\n", options)
	updateOptions := client.ScheduleUpdateOptions{
		DoUpdate: func(input client.ScheduleUpdateInput) (*client.ScheduleUpdate, error) {
			input.Description.Schedule.Spec = &options.Spec
			input.Description.Schedule.Action = options.Action
			return &client.ScheduleUpdate{
				Schedule: &input.Description.Schedule,
			}, nil
		},
	}
	if err := schedule.Update(l.ctx, updateOptions); err == nil {
		return nil
	}
	_, err := l.svcCtx.TemporalCli.ScheduleClient().Create(l.ctx, options)
	return err
}

func (l *vipLogic) nowTime(timezone string, now time.Time, workflowType string) int64 {
	loc := time.UTC
	if timezone != "" {
		loc, _ = time.LoadLocation(timezone)
	}
	now = now.In(loc)
	var t time.Time
	switch {
	case l.svcCtx.Config.Mode == service.DevMode || l.svcCtx.Config.Mode == service.TestMode || workflowType == VipPromotionBonusWorkflowQueue:
		t = time.Date(now.Year(), now.Month(), now.Day(), now.Hour(), (now.Minute()/10)*10, 0, 0, loc)
	case workflowType == VipLevelChangeWorkflowQueue:
		t = time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, loc)
	case workflowType == VipCashbackDistributionWorkflowQueue:
		t = time.Date(now.Year(), now.Month(), now.Day(), 8, 0, 0, 0, loc)
	}
	return t.UnixMilli()
}
