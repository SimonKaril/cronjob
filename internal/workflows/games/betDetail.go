package games

import (
	"context"
	"errors"
	"git.168tzi.com/cash/common/protocol/games"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/cronjob/internal/workflows/temporal"
	"github.com/zeromicro/go-zero/core/logx"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
	"time"
)

func (l *gamesLogic) StartGamesTranslationWorkflow() error {
	options := client.ScheduleOptions{
		ID: GamesBetDetailTranslationWorkflowQueue,
		Spec: client.ScheduleSpec{
			CronExpressions: []string{l.svcCtx.Config.CronjobInterval.GamesBetDetailTranslation},
		},
		Action: &client.ScheduleWorkflowAction{
			TaskQueue:                GamesBetDetailTranslationWorkflowQueue,
			Workflow:                 l.GamesTranslation,
			RetryPolicy:              temporal.DefaultRetryPolicy(),
			WorkflowExecutionTimeout: time.Minute * 10,
			WorkflowRunTimeout:       time.Minute * 10,
			WorkflowTaskTimeout:      time.Minute,
		},
	}
	err := l.Upsert(options, GamesBetDetailTranslationWorkflowQueue)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("Unable to start StartGamesTranslationWorkflow err(%+v)", err)
	}
	return err
}

// GamesTranslation workflow
func (l *gamesLogic) GamesTranslation(ctx workflow.Context, timezone string) error {
	logger := workflow.GetLogger(ctx)
	logger.Info("gamesTranslation start")
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())

	err := workflow.ExecuteActivity(ctx, l.GamesBetDetailTranslationActivity, context.Background()).Get(ctx, nil)
	if err != nil {
		logger.Error("GamesTranslation failed", "error", err)
		return err
	}

	return nil
}

// GamesBetDetailTranslationActivity 处理游戏多语言翻译
func (l *gamesLogic) GamesBetDetailTranslationActivity(ctx context.Context) error {
	logx.WithContext(l.ctx).Infof("GamesBetDetailTranslationActivity start")
	defer logx.WithContext(l.ctx).Infof("GamesBetDetailTranslationActivity end")
	resp, err := l.svcCtx.RpcCli.GamesRpcClient().ProcessLanguage(l.ctx, &games.ProcessLanguageRequest{})
	if err != nil {
		logx.WithContext(l.ctx).Infof("GamesBetDetailTranslationActivity err(%v)", err)
		return err
	}
	if resp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Infof("GamesBetDetailTranslationActivity err(%v)", resp.Message)
		return errors.New(resp.Message)
	}
	return nil
}
