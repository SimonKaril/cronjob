package userEvent

import (
	"context"
	"time"

	"git.168tzi.com/cash/common/trace"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// temporal workflow workflows queue
const (
	BroadcastUserOnlineWorkflowQueue = "broadcast-user-online-workflow-queue"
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
