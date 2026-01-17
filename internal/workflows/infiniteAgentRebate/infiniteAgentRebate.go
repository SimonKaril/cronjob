package infiniteAgentRebate

import (
	"context"
	"fmt"
	"math/rand/v2"
	"time"

	"git.168tzi.com/cash/common/protocol/reports"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/common/trace"
	"git.168tzi.com/cash/cronjob/base"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"git.168tzi.com/cash/cronjob/internal/workflows/temporal"
	"github.com/pkg/errors"
	"github.com/zeromicro/go-zero/core/logx"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
)

type InfiniteAgentRebateLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

const (
	InfiniteAgentRebateWorkflowQueue = "infinite-agent-rebate-workflows-queue"
)

func NewInfiniteAgentRebateLogic(svcCtx *svc.ServiceContext) *InfiniteAgentRebateLogic {
	return &InfiniteAgentRebateLogic{
		ctx:    trace.RecreateTraceContext(context.Background(), trace.Params{}),
		svcCtx: svcCtx,
	}
}

func (l *InfiniteAgentRebateLogic) StartInfiniteAgentRebateWorkflow(ctx *svc.ServiceContext) error {
	id := fmt.Sprintf("%s", InfiniteAgentRebateWorkflowQueue)
	// 调度配置
	options := client.ScheduleOptions{
		ID: id,
		Spec: client.ScheduleSpec{
			CronExpressions: []string{l.svcCtx.Config.CronjobInterval.InfiniteAgentRebateInterval},
		},
		Action: &client.ScheduleWorkflowAction{
			ID:        fmt.Sprintf("infinite_agent_rebate_workflow_%s", time.Now().Format(base.YearMonthDayFormat)),
			TaskQueue: InfiniteAgentRebateWorkflowQueue,
			Workflow:  l.InfiniteAgentRebate,
		},
	}
	schedule := l.svcCtx.TemporalCli.ScheduleClient().GetHandle(l.ctx, id)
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
		logx.WithContext(l.ctx).Errorf("Unable to start InfiniteAgentRebateWorkflow err(%+v)", err)
	}
	return err
}

func (l *InfiniteAgentRebateLogic) InfiniteAgentRebate(ctx workflow.Context) error {
	logger := workflow.GetLogger(ctx)
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())
	ctx = workflow.WithChildOptions(ctx, temporal.DefaultChildWorkflowOptions())

	// 获取公司列表
	companyInfoList, err := l.svcCtx.RpcCli.UserRpcClient().GetCompanyList(l.ctx, &users.GetCompanyListRequest{})
	if err != nil {
		logger.Error("InfiniteAgentRebate GetCompanyList error", "error", err.Error())
		return err
	}
	if companyInfoList == nil || companyInfoList.BaseResp == nil ||
		companyInfoList.BaseResp.Code != svcErr.Success ||
		len(companyInfoList.ElementList) == 0 {
		return err
	}

	// 每个公司开启一个子任务
	for _, companyInfo := range companyInfoList.ElementList {
		if companyInfo == nil || companyInfo.Company == nil ||
			companyInfo.Company.User == nil || companyInfo.Company.CompanyExtra == nil ||
			len(companyInfo.Company.CompanyExtra.Timezone) == 0 {
			continue
		}
		companyId := companyInfo.Company.User.CompanyId
		companyTimeZone := companyInfo.Company.CompanyExtra.Timezone

		err := workflow.ExecuteChildWorkflow(ctx, l.InfiniteAgentRebateProductHandler, companyTimeZone, companyId).Get(ctx, nil)
		if err != nil {
			logger.Error("InfiniteAgentRebateProductHandler error",
				"error", err,
				"timezone", companyTimeZone,
				"companyId", companyId)
			return err
		}
		workflow.Sleep(ctx, time.Duration(rand.Int32N(100))*time.Millisecond)
	}
	return nil
}

func (l *InfiniteAgentRebateLogic) InfiniteAgentRebateProductHandler(ctx workflow.Context, companyTimezone string, companyId int64) error {
	logger := workflow.GetLogger(ctx)
	// ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())
	logger.Info("InfiniteAgentRebateProductHandler",
		"companyTimezone", companyTimezone,
		"companyId", companyId,
	)

	tz, err := time.LoadLocation(companyTimezone)

	if err != nil {
		logger.Error("LoadLocation error", "error", err.Error())
		return nil
	}

	// 根据公司时区获取当前时间
	now := time.Now().In(tz)

	// 获取统计日期
	statDate := now.Format(base.YearMonthDayFormat)

	logger.Info("InfiniteAgentRebateProductHandler statDate", "statDate", statDate)

	// 获取 待派发明细(分页获取)
	resp, err := l.svcCtx.RpcCli.ReportRpcClient().GenDailyAgentProfileDetail(l.ctx, &reports.GenDailyAgentProfileDetailRequest{
		CompanyId: companyId,
		StatDate:  statDate,
	})

	logger.Info("InfiniteAgentRebateProductHandler GenInfiniteAgentRebateDetail:", "response", resp, "error", err)
	if err != nil {
		logger.Error("InfiniteAgentRebateProductHandler GenDailyAgentProfileDetail error", "error", err.Error())
		return err
	}
	if resp.BaseResp.Code != svcErr.Success {
		logger.Error("InfiniteAgentRebateProductHandler GenDailyAgentProfileDetail error", "error", resp.BaseResp.Message)
		return errors.New(resp.BaseResp.Message)
	}

	// 遍历待派发明细，发放返佣

	// 这一批发发放完成后，修改待派发明细状态为已派发

	return nil
}
