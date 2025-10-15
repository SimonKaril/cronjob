package games

import (
	"context"
	"git.168tzi.com/cash/common/trace"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"github.com/zeromicro/go-zero/core/logx"
	"go.temporal.io/sdk/client"
)

// temporal workflow workflows queue
const (
	GamesBetDetailTranslationWorkflowQueue = "games-bet-detail-translation-workflows-queue"
	GamesTranslationCrowdinWorkflowQueue   = "games-translation-crowdin-workflows-queue"
)

type gamesLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	now    int64
}

func NewGamesLogic(svcCtx *svc.ServiceContext) *gamesLogic {
	return &gamesLogic{
		ctx:    trace.NewContextWithTrace(context.Background()),
		svcCtx: svcCtx,
	}
}

func (l *gamesLogic) Upsert(options client.ScheduleOptions, id string) error {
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
