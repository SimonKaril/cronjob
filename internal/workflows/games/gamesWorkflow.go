package games

import (
	"context"
	"time"

	"git.168tzi.com/cash/common/protocol/games"
	"git.168tzi.com/cash/cronjob/internal/svc"
	temporalUtil "git.168tzi.com/cash/cronjob/internal/workflows/temporal"
	"github.com/zeromicro/go-zero/core/logx"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
)

const (
	// Workflow队列名称
	GamesSyncWorkflowQueue        = "games-sync-workflow-queue"
	GamesBetWorkflowQueue         = "games-bet-workflow-queue"
	GamesCompanyTaskWorkflowQueue = "games-company-task-workflow-queue"
	BalanceChangeWorkflowQueue    = "balance-change-workflow-queue"
	GameTypeNameSyncWorkflowQueue = "game-type-name-sync-workflow-queue"
)

type GamesWorkflowLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewGamesWorkflowLogic(ctx *svc.ServiceContext) *GamesWorkflowLogic {
	return &GamesWorkflowLogic{
		ctx:    context.Background(),
		svcCtx: ctx,
	}
}

// ========== Activity定义 ==========

// GamesSyncActivity 游戏同步Activity
func (l *GamesWorkflowLogic) GamesSyncActivity(ctx context.Context) error {
	logger := logx.WithContext(ctx)
	logger.Info("GamesSyncActivity started")

	resp, err := l.svcCtx.RpcCli.GamesRpcClient().TriggerGamesSync(ctx, &games.TriggerGamesSyncRequest{})
	if err != nil {
		logger.Errorf("GamesSyncActivity RPC call failed: %v", err)
		return err
	}

	if resp.BaseResp == nil || resp.BaseResp.Code != 0 {
		msg := "unknown error"
		if resp.BaseResp != nil {
			msg = resp.BaseResp.Message
		}
		logger.Errorf("GamesSyncActivity failed: %s", msg)
		return err
	}

	logger.Info("GamesSyncActivity completed successfully")
	return nil
}

// GamesBetActivity 游戏投注Activity
func (l *GamesWorkflowLogic) GamesBetActivity(ctx context.Context) error {
	logger := logx.WithContext(ctx)
	logger.Info("GamesBetActivity started")

	resp, err := l.svcCtx.RpcCli.GamesRpcClient().TriggerGamesBet(ctx, &games.TriggerGamesBetRequest{})
	if err != nil {
		logger.Errorf("GamesBetActivity RPC call failed: %v", err)
		return err
	}

	if resp.BaseResp == nil || resp.BaseResp.Code != 0 {
		msg := "unknown error"
		if resp.BaseResp != nil {
			msg = resp.BaseResp.Message
		}
		logger.Errorf("GamesBetActivity failed: %s", msg)
		return err
	}

	logger.Info("GamesBetActivity completed successfully")
	return nil
}

// GamesCompanyTaskActivity 游戏公司任务Activity
func (l *GamesWorkflowLogic) GamesCompanyTaskActivity(ctx context.Context) error {
	logger := logx.WithContext(ctx)
	logger.Info("GamesCompanyTaskActivity started")

	resp, err := l.svcCtx.RpcCli.GamesRpcClient().TriggerGamesCompanyTask(ctx, &games.TriggerGamesCompanyTaskRequest{})
	if err != nil {
		logger.Errorf("GamesCompanyTaskActivity RPC call failed: %v", err)
		return err
	}

	if resp.BaseResp == nil || resp.BaseResp.Code != 0 {
		msg := "unknown error"
		if resp.BaseResp != nil {
			msg = resp.BaseResp.Message
		}
		logger.Errorf("GamesCompanyTaskActivity failed: %s", msg)
		return err
	}

	logger.Info("GamesCompanyTaskActivity completed successfully")
	return nil
}

// BalanceChangeActivity 余额变更Activity
func (l *GamesWorkflowLogic) BalanceChangeActivity(ctx context.Context) error {
	logger := logx.WithContext(ctx)
	logger.Info("BalanceChangeActivity started")

	resp, err := l.svcCtx.RpcCli.GamesRpcClient().TriggerBalanceChange(ctx, &games.TriggerBalanceChangeRequest{})
	if err != nil {
		logger.Errorf("BalanceChangeActivity RPC call failed: %v", err)
		return err
	}

	if resp.BaseResp == nil || resp.BaseResp.Code != 0 {
		msg := "unknown error"
		if resp.BaseResp != nil {
			msg = resp.BaseResp.Message
		}
		logger.Errorf("BalanceChangeActivity failed: %s", msg)
		return err
	}

	logger.Info("BalanceChangeActivity completed successfully")
	return nil
}

// GameTypeNameSyncActivity 游戏类型名称同步Activity
func (l *GamesWorkflowLogic) GameTypeNameSyncActivity(ctx context.Context) error {
	logger := logx.WithContext(ctx)
	logger.Info("GameTypeNameSyncActivity started")

	resp, err := l.svcCtx.RpcCli.GamesRpcClient().TriggerGameTypeNameSync(ctx, &games.TriggerBalanceChangeRequest{})
	if err != nil {
		logger.Errorf("GameTypeNameSyncActivity RPC call failed: %v", err)
		return err
	}

	if resp.BaseResp == nil || resp.BaseResp.Code != 0 {
		msg := "unknown error"
		if resp.BaseResp != nil {
			msg = resp.BaseResp.Message
		}
		logger.Errorf("GameTypeNameSyncActivity failed: %s", msg)
		return err
	}

	logger.Info("GameTypeNameSyncActivity completed successfully")
	return nil
}

// ========== Workflow定义 ==========

// GamesSyncWorkflow 游戏同步Workflow
func (l *GamesWorkflowLogic) GamesSyncWorkflow(ctx workflow.Context) error {
	logger := workflow.GetLogger(ctx)
	logger.Info("GamesSyncWorkflow started")

	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Minute, // 游戏同步可能需要较长时间
		RetryPolicy:         temporalUtil.DefaultRetryPolicy(),
	})

	err := workflow.ExecuteActivity(ctx, l.GamesSyncActivity).Get(ctx, nil)
	if err != nil {
		logger.Error("GamesSyncWorkflow failed", "error", err)
		return err
	}

	logger.Info("GamesSyncWorkflow completed successfully")
	return nil
}

// GamesBetWorkflow 游戏投注Workflow
func (l *GamesWorkflowLogic) GamesBetWorkflow(ctx workflow.Context) error {
	logger := workflow.GetLogger(ctx)
	logger.Info("GamesBetWorkflow started")

	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 60 * time.Minute, // GameBet处理可能需要更长时间
		RetryPolicy:         temporalUtil.DefaultRetryPolicy(),
	})

	err := workflow.ExecuteActivity(ctx, l.GamesBetActivity).Get(ctx, nil)
	if err != nil {
		logger.Error("GamesBetWorkflow failed", "error", err)
		return err
	}

	logger.Info("GamesBetWorkflow completed successfully")
	return nil
}

// GamesCompanyTaskWorkflow 游戏公司任务Workflow
func (l *GamesWorkflowLogic) GamesCompanyTaskWorkflow(ctx workflow.Context) error {
	logger := workflow.GetLogger(ctx)
	logger.Info("GamesCompanyTaskWorkflow started")

	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Minute,
		RetryPolicy:         temporalUtil.DefaultRetryPolicy(),
	})

	err := workflow.ExecuteActivity(ctx, l.GamesCompanyTaskActivity).Get(ctx, nil)
	if err != nil {
		logger.Error("GamesCompanyTaskWorkflow failed", "error", err)
		return err
	}

	logger.Info("GamesCompanyTaskWorkflow completed successfully")
	return nil
}

// BalanceChangeWorkflow 余额变更Workflow
func (l *GamesWorkflowLogic) BalanceChangeWorkflow(ctx workflow.Context) error {
	logger := workflow.GetLogger(ctx)
	logger.Info("BalanceChangeWorkflow started")

	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Minute, // 余额变更通常很快
		RetryPolicy:         temporalUtil.DefaultRetryPolicy(),
	})

	err := workflow.ExecuteActivity(ctx, l.BalanceChangeActivity).Get(ctx, nil)
	if err != nil {
		logger.Error("BalanceChangeWorkflow failed", "error", err)
		return err
	}

	logger.Info("BalanceChangeWorkflow completed successfully")
	return nil
}

// GameTypeNameSyncWorkflow 游戏类型名称同步Workflow
func (l *GamesWorkflowLogic) GameTypeNameSyncWorkflow(ctx workflow.Context) error {
	logger := workflow.GetLogger(ctx)
	logger.Info("GameTypeNameSyncWorkflow started")

	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Minute, // 同步可能需要较长时间
		RetryPolicy:         temporalUtil.DefaultRetryPolicy(),
	})

	err := workflow.ExecuteActivity(ctx, l.GameTypeNameSyncActivity).Get(ctx, nil)
	if err != nil {
		logger.Error("GameTypeNameSyncWorkflow failed", "error", err)
		return err
	}

	logger.Info("GameTypeNameSyncWorkflow completed successfully")
	return nil
}

// ========== 启动调度任务 ==========

// StartGamesSyncTask 启动游戏同步定时任务
func (l *GamesWorkflowLogic) StartGamesSyncTask() error {
	scheduleID := "games-sync-schedule"
	options := client.ScheduleOptions{
		ID: scheduleID,
		Spec: client.ScheduleSpec{
			CronExpressions: []string{l.svcCtx.Config.CronjobInterval.GamesSyncInterval},
		},
		Action: &client.ScheduleWorkflowAction{
			TaskQueue:                GamesSyncWorkflowQueue,
			Workflow:                 l.GamesSyncWorkflow,
			WorkflowExecutionTimeout: 1 * time.Hour,
			WorkflowRunTimeout:       1 * time.Hour,
			WorkflowTaskTimeout:      time.Minute,
			RetryPolicy:              temporalUtil.DefaultRetryPolicy(),
		},
	}

	handle, err := l.svcCtx.TemporalCli.ScheduleClient().Create(l.ctx, options)
	if err != nil {
		logx.Errorf("Failed to create GamesSyncTask schedule: %v", err)
		return err
	}

	logx.Infof("GamesSyncTask schedule created successfully: %s", handle.GetID())
	return nil
}

// StartGamesBetTask 启动游戏投注定时任务
func (l *GamesWorkflowLogic) StartGamesBetTask() error {
	scheduleID := "games-bet-schedule"
	options := client.ScheduleOptions{
		ID: scheduleID,
		Spec: client.ScheduleSpec{
			CronExpressions: []string{l.svcCtx.Config.CronjobInterval.GamesBetInterval},
		},
		Action: &client.ScheduleWorkflowAction{
			TaskQueue:                GamesBetWorkflowQueue,
			Workflow:                 l.GamesBetWorkflow,
			WorkflowExecutionTimeout: 2 * time.Hour,
			WorkflowRunTimeout:       2 * time.Hour,
			WorkflowTaskTimeout:      time.Minute,
			RetryPolicy:              temporalUtil.DefaultRetryPolicy(),
		},
	}

	handle, err := l.svcCtx.TemporalCli.ScheduleClient().Create(l.ctx, options)
	if err != nil {
		logx.Errorf("Failed to create GamesBetTask schedule: %v", err)
		return err
	}

	logx.Infof("GamesBetTask schedule created successfully: %s", handle.GetID())
	return nil
}

// StartGamesCompanyTask 启动游戏公司任务
func (l *GamesWorkflowLogic) StartGamesCompanyTask() error {
	scheduleID := "games-company-task-schedule"
	options := client.ScheduleOptions{
		ID: scheduleID,
		Spec: client.ScheduleSpec{
			CronExpressions: []string{l.svcCtx.Config.CronjobInterval.GamesCompanyTaskInterval},
		},
		Action: &client.ScheduleWorkflowAction{
			TaskQueue:                GamesCompanyTaskWorkflowQueue,
			Workflow:                 l.GamesCompanyTaskWorkflow,
			WorkflowExecutionTimeout: 1 * time.Hour,
			WorkflowRunTimeout:       1 * time.Hour,
			WorkflowTaskTimeout:      time.Minute,
			RetryPolicy:              temporalUtil.DefaultRetryPolicy(),
		},
	}

	handle, err := l.svcCtx.TemporalCli.ScheduleClient().Create(l.ctx, options)
	if err != nil {
		logx.Errorf("Failed to create GamesCompanyTask schedule: %v", err)
		return err
	}

	logx.Infof("GamesCompanyTask schedule created successfully: %s", handle.GetID())
	return nil
}

// StartBalanceChangeTask 启动余额变更任务
func (l *GamesWorkflowLogic) StartBalanceChangeTask() error {
	scheduleID := "balance-change-schedule"
	options := client.ScheduleOptions{
		ID: scheduleID,
		Spec: client.ScheduleSpec{
			CronExpressions: []string{l.svcCtx.Config.CronjobInterval.BalanceChangeInterval},
		},
		Action: &client.ScheduleWorkflowAction{
			TaskQueue:                BalanceChangeWorkflowQueue,
			Workflow:                 l.BalanceChangeWorkflow,
			WorkflowExecutionTimeout: 10 * time.Minute,
			WorkflowRunTimeout:       10 * time.Minute,
			WorkflowTaskTimeout:      time.Minute,
			RetryPolicy:              temporalUtil.DefaultRetryPolicy(),
		},
	}

	handle, err := l.svcCtx.TemporalCli.ScheduleClient().Create(l.ctx, options)
	if err != nil {
		logx.Errorf("Failed to create BalanceChangeTask schedule: %v", err)
		return err
	}

	logx.Infof("BalanceChangeTask schedule created successfully: %s", handle.GetID())
	return nil
}

// StartGameTypeNameSyncTask 启动游戏类型名称同步任务（每小时执行一次）
func (l *GamesWorkflowLogic) StartGameTypeNameSyncTask() error {
	scheduleID := "game-type-name-sync-schedule"
	options := client.ScheduleOptions{
		ID: scheduleID,
		Spec: client.ScheduleSpec{
			CronExpressions: []string{l.svcCtx.Config.CronjobInterval.GameTypeNameSyncInterval},
		},
		Action: &client.ScheduleWorkflowAction{
			TaskQueue:                GameTypeNameSyncWorkflowQueue,
			Workflow:                 l.GameTypeNameSyncWorkflow,
			WorkflowExecutionTimeout: 1 * time.Hour,
			WorkflowRunTimeout:       1 * time.Hour,
			WorkflowTaskTimeout:      time.Minute,
			RetryPolicy:              temporalUtil.DefaultRetryPolicy(),
		},
	}

	err := l.Upsert(options, GamesTranslationCrowdinWorkflowQueue)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("Unable to start StartGamesTranslationWorkflow err(%+v)", err)
	}

	return nil
}

// StartGamesTemporalTasks 启动所有Games相关的Temporal定时任务
func StartGamesTemporalTasks(ctx *svc.ServiceContext) {
	logic := NewGamesWorkflowLogic(ctx)

	// 启动游戏同步任务
	if err := logic.StartGamesSyncTask(); err != nil {
		logx.Errorf("Failed to start GamesSyncTask: %v", err)
	} else {
		logx.Infof("GamesSyncTask started with schedule: %s", ctx.Config.CronjobInterval.GamesSyncInterval)
	}

	// 启动游戏投注任务
	if err := logic.StartGamesBetTask(); err != nil {
		logx.Errorf("Failed to start GamesBetTask: %v", err)
	} else {
		logx.Infof("GamesBetTask started with schedule: %s", ctx.Config.CronjobInterval.GamesBetInterval)
	}

	// 启动游戏公司任务
	if err := logic.StartGamesCompanyTask(); err != nil {
		logx.Errorf("Failed to start GamesCompanyTask: %v", err)
	} else {
		logx.Infof("GamesCompanyTask started with schedule: %s", ctx.Config.CronjobInterval.GamesCompanyTaskInterval)
	}

	// 启动余额变更任务
	if err := logic.StartBalanceChangeTask(); err != nil {
		logx.Errorf("Failed to start BalanceChangeTask: %v", err)
	} else {
		logx.Infof("BalanceChangeTask started with schedule: %s", ctx.Config.CronjobInterval.BalanceChangeInterval)
	}

	// 启动游戏类型名称同步任务
	if err := logic.StartGameTypeNameSyncTask(); err != nil {
		logx.Errorf("Failed to start GameTypeNameSyncTask: %v", err)
	} else {
		logx.Infof("GameTypeNameSyncTask started with schedule: %s", ctx.Config.CronjobInterval.GameTypeNameSyncInterval)
	}

	logx.Info("All Games Temporal tasks initialization completed")
}

func (l *GamesWorkflowLogic) Upsert(options client.ScheduleOptions, id string) error {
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
