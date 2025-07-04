package clearGuest

import (
	"context"
	"fmt"
	"time"

	"git.168tzi.com/cash/common/protocol/finance"
	"git.168tzi.com/cash/common/protocol/games"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/common/trace"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"git.168tzi.com/cash/cronjob/internal/workflows/temporal"
	"github.com/zeromicro/go-zero/core/logx"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
)

const (
	ClearGuestWorkflowQueue = "clear-guest-workflows-queue"
)

type guestLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewGuestLogic(svcCtx *svc.ServiceContext) *guestLogic {
	return &guestLogic{
		ctx:    trace.NewContextWithTrace(context.Background()),
		svcCtx: svcCtx,
	}
}

func (l *guestLogic) StartClearGuestWorkflow() error {
	options := client.ScheduleOptions{
		ID: ClearGuestWorkflowQueue,
		Spec: client.ScheduleSpec{
			CronExpressions: []string{l.svcCtx.Config.CronjobInterval.CleanupGuestDataInterval},
		},
		Action: &client.ScheduleWorkflowAction{
			TaskQueue:                ClearGuestWorkflowQueue,
			Workflow:                 l.ClearGuestWorkflow,
			ID:                       fmt.Sprintf("%s-%d", ClearGuestWorkflowQueue, time.Now().Unix()),
			RetryPolicy:              temporal.DefaultRetryPolicy(),
			WorkflowExecutionTimeout: time.Minute * 30,
			WorkflowRunTimeout:       time.Minute * 30,
			WorkflowTaskTimeout:      time.Minute,
		},
	}
	schedule := l.svcCtx.TemporalCli.ScheduleClient().GetHandle(l.ctx, ClearGuestWorkflowQueue)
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
	if err != nil {
		logx.WithContext(l.ctx).Errorf("Unable to start ClearGuestWorkflow err(%+v)", err)
	}
	return err
}

// ClearGuestWorkflow workflow
func (l *guestLogic) ClearGuestWorkflow(ctx workflow.Context) error {
	logger := workflow.GetLogger(ctx)
	logger.Info("ClearGuestWorkflow start")
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())
	var guestIds []int64
	// 软删除游客用户activity
	err := workflow.ExecuteActivity(ctx, l.DeleteGuestUsers, false).Get(ctx, &guestIds)
	if err != nil {
		logger.Error("DeleteGuestUsers failed", "error", err)
		return err
	}
	if len(guestIds) == 0 {
		logger.Info("No guest users to delete")
		return nil
	}
	// 删除游客钱包activity
	err = workflow.ExecuteActivity(ctx, l.DeleteGuestWallets, guestIds).Get(ctx, nil)
	if err != nil {
		logger.Error("DeleteGuestWallets with hard delete failed", "error", err)
		return err
	}
	// 刪除遊客下注數據 activity
	err = workflow.ExecuteActivity(ctx, l.DeleteGuestBetDetail, guestIds).Get(ctx, nil)
	if err != nil {
		logger.Error("DeleteGuestBetDetail with hard delete failed", "error", err)
		return err
	}
	/*	err = workflow.ExecuteActivity(ctx, l.DeleteGuestUsers, true).Get(ctx, nil)
		if err != nil {
			logger.Error("DeleteGuestUsers with hard delete failed", "error", err)
			return err
		}*/
	logger.Info("ClearGuestWorkflow completed successfully")
	return nil
}

func (l *guestLogic) DeleteGuestUsers(hardDelete bool) ([]int64, error) {
	ctx := trace.NewContextWithTrace(context.Background())
	resp, err := l.svcCtx.RpcCli.UserRpcClient().DeleteGuest(ctx, &users.DeleteGuestRequest{IsHardDelete: hardDelete})
	if err != nil {
		logx.WithContext(ctx).Errorf("DeleteGuestUsers failed: %v", err)
		return nil, err
	}
	if resp.BaseResp.Code != svcErr.Success {
		logx.WithContext(ctx).Errorf("DeleteGuestUsers failed: %v", resp.BaseResp)
		return nil, fmt.Errorf("DeleteGuestUsers failed: %v", resp.BaseResp)
	}
	return resp.Ids, nil
}

func (l *guestLogic) DeleteGuestWallets(guestIds []int64) error {
	ctx := trace.NewContextWithTrace(context.Background())
	resp, err := l.svcCtx.RpcCli.FinanceRpcClient().DeleteGuestWallet(ctx, &finance.DeleteGuestWalletRequest{UserIds: guestIds})
	if err != nil {
		logx.WithContext(ctx).Errorf("DeleteGuestWallets failed: %v", err)
		return err
	}
	if resp.BaseResp.Code != svcErr.Success {
		logx.WithContext(ctx).Errorf("DeleteGuestWallets failed: %v", resp.BaseResp)
		return fmt.Errorf("DeleteGuestWallets failed: %v", resp.BaseResp)
	}
	return nil
}

// DeleteGuestBetDetail 清除訪客下注數據
func (l *guestLogic) DeleteGuestBetDetail(guestIds []int64) error {
	ctx := trace.NewContextWithTrace(context.Background())
	resp, err := l.svcCtx.RpcCli.GamesRpcClient().DeleteGuestBetDetail(ctx, &games.DeleteGuestBetDetailRequest{UserIds: guestIds})
	if err != nil {
		logx.WithContext(ctx).Errorf("DeleteGuestBetDetail failed: %v", err)
		return err
	}
	if resp.BaseResp.Code != svcErr.Success {
		logx.WithContext(ctx).Errorf("DeleteGuestBetDetail failed: %v", resp.BaseResp)
		return fmt.Errorf("DeleteGuestBetDetail failed: %v", resp.BaseResp)
	}
	return nil
}
