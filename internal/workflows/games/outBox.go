package games

import (
	"context"
	"errors"
	"time"

	"git.168tzi.com/cash/common/protocol/games"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/common/trace"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"git.168tzi.com/cash/cronjob/internal/workflows/temporal"
	"github.com/zeromicro/go-zero/core/logx"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
	"golang.org/x/sync/errgroup"
)

// temporal workflow workflows queue
const (
	GamesOurBoxWorkflowQueue = "games-out-box-workflows-queue"
)

type outBoxLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	now    int64
}

func NewOutBoxLogic(svcCtx *svc.ServiceContext) *outBoxLogic {
	return &outBoxLogic{
		ctx:    trace.NewContextWithTrace(context.Background()),
		svcCtx: svcCtx,
	}
}

func (l *outBoxLogic) StartOutBoxWorkflow() error {
	options := client.ScheduleOptions{
		ID: GamesOurBoxWorkflowQueue,
		Spec: client.ScheduleSpec{
			CronExpressions: []string{l.svcCtx.Config.CronjobInterval.GamesOurBoxWorkflowQueue},
			TimeZoneName:    "Asia/Shanghai",
		},
		Action: &client.ScheduleWorkflowAction{
			TaskQueue:                GamesOurBoxWorkflowQueue,
			Workflow:                 l.GamesOutBox,
			RetryPolicy:              temporal.DefaultRetryPolicy(),
			WorkflowExecutionTimeout: time.Minute * 20,
			WorkflowRunTimeout:       time.Minute * 20,
			WorkflowTaskTimeout:      time.Minute * 20,
		},
	}
	err := l.Upsert(options, GamesOurBoxWorkflowQueue)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("Unable to start StartGamesTranslationWorkflow err(%+v)", err)
	}
	return err
}

// GamesOutBox workflow
func (l *outBoxLogic) GamesOutBox(ctx workflow.Context) error {
	logger := workflow.GetLogger(ctx)
	logger.Info("GamesOutBox start")
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())

	err := workflow.ExecuteActivity(ctx, l.GamesOutBoxActivity, context.Background()).Get(ctx, nil)
	if err != nil {
		logger.Error("GamesOutBox failed", "error", err)
		return err
	}

	return nil
}

// GamesOutBoxActivity 处理games outbox信息
func (l *outBoxLogic) GamesOutBoxActivity(ctx context.Context) error {
	logx.WithContext(l.ctx).Infof("GamesOutBoxActivity start")
	defer logx.WithContext(l.ctx).Infof("GamesOutBoxActivity end")

	// 1. 获取全平台公司列表
	resCompanyList, err := l.svcCtx.RpcCli.UserRpcClient().GetCompanyList(l.ctx, &users.GetCompanyListRequest{})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("GamesOutBoxActivity failed: %v", err)
		return err
	}
	if resCompanyList.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("GamesOutBoxActivity MsgCode error, Msg: %v", resCompanyList.BaseResp.Message)
		return errors.New(resCompanyList.BaseResp.Message)
	}

	eg, _ := errgroup.WithContext(l.ctx)
	for _, item := range resCompanyList.ElementList {
		eg.Go(func() error {
			resp, err := l.svcCtx.RpcCli.GamesRpcClient().TriggerGamesOutBoxSync(l.ctx, &games.TriggerGamesOutBoxSyncRequest{
				CompanyId: item.Company.User.CompanyId,
			})
			if err != nil {
				logx.WithContext(l.ctx).Infof("GamesOutBoxActivity err(%v)", err)
				return err
			}
			if resp.BaseResp.Code != svcErr.Success {
				logx.WithContext(l.ctx).Infof("GamesOutBoxActivity err(%v)", resp.BaseResp.Message)
				return errors.New(resp.BaseResp.Message)
			}
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		return err
	}

	return nil
}

func (l *outBoxLogic) Upsert(options client.ScheduleOptions, id string) error {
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
