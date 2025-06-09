package temporal

import (
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

func DefaultRetryPolicy() *temporal.RetryPolicy {
	return &temporal.RetryPolicy{
		InitialInterval:        time.Second,
		BackoffCoefficient:     2.0,
		MaximumInterval:        600 * time.Second,
		MaximumAttempts:        10,
		NonRetryableErrorTypes: []string{},
	}
}

func DefaultActivityOptions() workflow.ActivityOptions {
	return workflow.ActivityOptions{
		StartToCloseTimeout: time.Minute,
		RetryPolicy:         DefaultRetryPolicy(),
	}
}

func DefaultChildWorkflowOptions() workflow.ChildWorkflowOptions {
	return workflow.ChildWorkflowOptions{
		WorkflowExecutionTimeout: time.Minute * 15,
		WorkflowTaskTimeout:      time.Minute,
		RetryPolicy:              DefaultRetryPolicy(),
	}
}
