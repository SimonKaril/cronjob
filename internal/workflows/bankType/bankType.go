package bankType

import (
	"context"
	"time"

	"git.168tzi.com/cash/common/trace"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/service"
	"go.temporal.io/sdk/client"
)

const (
	// 银行类型自动分类工作流队列
	AutoClassifyWorkflowQueue = "bankType-auto-classify-queue"
)

func NewLogic(svcCtx *svc.ServiceContext) *logic {
	return &logic{
		ctx:    trace.NewContextWithTrace(context.Background()),
		svcCtx: svcCtx,
	}
}

type logic struct {
	ctx      context.Context
	svcCtx   *svc.ServiceContext
	now      int64
	dayStart int64
}

func (l *logic) dayStartTime(timezone string, now time.Time) int64 {
	loc := time.UTC
	if timezone != "" {
		loc, _ = time.LoadLocation(timezone)
	}
	now = now.In(loc)
	var t time.Time
	if l.svcCtx.Config.Mode == service.DevMode || l.svcCtx.Config.Mode == service.TestMode {
		t = time.Date(now.Year(), now.Month(), now.Day(), now.Hour(), (now.Minute()/20)*20, 0, 0, loc)
	} else {
		t = time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, loc)
	}
	return t.UnixMilli()
}

func (l *logic) Upsert(options client.ScheduleOptions, id string) error {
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
