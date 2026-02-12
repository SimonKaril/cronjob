package games

import (
	"context"
	"errors"
	"time"

	"git.168tzi.com/cash/common/protocol/games"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/cronjob/internal/workflows/temporal"
	"github.com/zeromicro/go-zero/core/logx"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
)

func (l *gamesLogic) StartGamesCrowdinDownloadWorkflow() error {
	options := client.ScheduleOptions{
		ID: GamesTranslationCrowdinWorkflowQueue,
		Spec: client.ScheduleSpec{
			CronExpressions: []string{l.svcCtx.Config.CronjobInterval.GamesTranslationCrowdinWorkflowQueue},
			TimeZoneName:    "Asia/Shanghai",
		},
		Action: &client.ScheduleWorkflowAction{
			TaskQueue:                GamesTranslationCrowdinWorkflowQueue,
			Workflow:                 l.GamesCrowdinDownload,
			RetryPolicy:              temporal.DefaultRetryPolicy(),
			WorkflowExecutionTimeout: time.Minute * 10,
			WorkflowRunTimeout:       time.Minute * 10,
			WorkflowTaskTimeout:      time.Minute,
		},
	}
	err := l.Upsert(options, GamesTranslationCrowdinWorkflowQueue)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("Unable to start StartGamesTranslationWorkflow err(%+v)", err)
	}
	return err
}

// GamesCrowdinDownload workflow
func (l *gamesLogic) GamesCrowdinDownload(ctx workflow.Context) error {
	logger := workflow.GetLogger(ctx)
	logger.Info("gamesTranslation start")
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())

	err := workflow.ExecuteActivity(ctx, l.GamesCrowdinDownloadActivity, context.Background()).Get(ctx, nil)
	if err != nil {
		logger.Error("GamesTranslation failed", "error", err)
		return err
	}

	return nil
}

// GamesCrowdinDownloadActivity 处理crowdin下载
func (l *gamesLogic) GamesCrowdinDownloadActivity(ctx context.Context) error {
	logx.WithContext(l.ctx).Infof("GamesCrowdinDownloadActivity start")
	defer logx.WithContext(l.ctx).Infof("GamesCrowdinDownloadActivity end")
	resp, err := l.svcCtx.RpcCli.GamesRpcClient().ProcessCrowdinLanguage(l.ctx, &games.ProcessLanguageRequest{})
	if err != nil {
		logx.WithContext(l.ctx).Infof("GamesCrowdinDownloadActivity err(%v)", err)
		return err
	}
	if resp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Infof("GamesCrowdinDownloadActivity err(%v)", resp.Message)
		return errors.New(resp.Message)
	}
	return nil
}
