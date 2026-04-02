package userEvent

import (
	"context"
	"time"

	"git.168tzi.com/cash/common/trace"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"github.com/zeromicro/go-zero/core/logx"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// temporal workflow workflows queue
const (
	BroadcastUserOnlineWorkflowQueue                   = "broadcast-user-online-workflow-queue"
	BroadcastUserOnlineCountSingleCompanyWorkflowQueue = "broadcast-user-online-count-single-company-workflows-queue"
)

type UserEventLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewUserEventLogic(svcCtx *svc.ServiceContext) *UserEventLogic {
	return &UserEventLogic{
		ctx:    trace.RecreateTraceContext(context.Background(), trace.Params{}),
		svcCtx: svcCtx,
	}
}

func (l *UserEventLogic) BroadcastUserOnlineActivityOptions() workflow.ActivityOptions {
	return workflow.ActivityOptions{
		ScheduleToCloseTimeout: 5 * time.Minute,
		StartToCloseTimeout:    time.Minute,
		RetryPolicy:            l.BroadcastUserOnlinePolicy(),
	}
}

func (l *UserEventLogic) BroadcastUserOnlinePolicy() *temporal.RetryPolicy {
	return &temporal.RetryPolicy{
		InitialInterval:        time.Minute,
		BackoffCoefficient:     2.0,
		MaximumInterval:        600 * time.Second,
		MaximumAttempts:        3,
		NonRetryableErrorTypes: []string{},
	}
}

func (l *UserEventLogic) Upsert(options client.ScheduleOptions, id string) error {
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
