package agentProfile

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

type AgentProfileLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

const (
	AgentProfileDailyWorkflowQueue = "agent-profile-daily-workflows-queue"
)

func NewAgentProfileLogic(svcCtx *svc.ServiceContext) *AgentProfileLogic {
	return &AgentProfileLogic{
		ctx:    trace.RecreateTraceContext(context.Background(), trace.Params{}),
		svcCtx: svcCtx,
	}
}

func (l *AgentProfileLogic) StartAgentProfileDailyWorkflow(ctx *svc.ServiceContext) error {
	id := fmt.Sprintf("%s", AgentProfileDailyWorkflowQueue)
	options := client.ScheduleOptions{
		ID: id,
		Spec: client.ScheduleSpec{
			CronExpressions: []string{l.svcCtx.Config.CronjobInterval.AgentProfileDailyInterval},
		},
		Action: &client.ScheduleWorkflowAction{
			ID:        fmt.Sprintf("agent_profile_daily_workflow"),
			TaskQueue: AgentProfileDailyWorkflowQueue,
			Workflow:  l.AgentProfileDaily,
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
		logx.WithContext(l.ctx).Errorf("Unable to start AgentProfileDailyWorkflow err(%+v)", err)
	}
	return err
}

func (l *AgentProfileLogic) AgentProfileDaily(ctx workflow.Context) error {
	logger := workflow.GetLogger(ctx)
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())
	ctx = workflow.WithChildOptions(ctx, temporal.DefaultChildWorkflowOptions())

	// 获取公司列表
	companyInfoList, err := l.svcCtx.RpcCli.UserRpcClient().GetCompanyList(l.ctx, &users.GetCompanyListRequest{})
	if err != nil {
		logger.Error("AgentProfileDaily GetCompanyList error", "error", err.Error())
		return err
	}
	if companyInfoList == nil || companyInfoList.BaseResp == nil ||
		companyInfoList.BaseResp.Code != svcErr.Success ||
		len(companyInfoList.ElementList) == 0 {
		return err
	}

	for _, companyInfo := range companyInfoList.ElementList {
		if companyInfo == nil || companyInfo.Company == nil ||
			companyInfo.Company.User == nil || companyInfo.Company.CompanyExtra == nil ||
			len(companyInfo.Company.CompanyExtra.Timezone) == 0 {
			continue
		}
		companyId := companyInfo.Company.User.CompanyId
		companyTimeZone := companyInfo.Company.CompanyExtra.Timezone

		err := workflow.ExecuteChildWorkflow(ctx, l.AgentProfileDailyProductHandler, companyTimeZone, companyId).Get(ctx, nil)
		if err != nil {
			logger.Error("agentCommissionRebateProductCron error",
				"error", err,
				"timezone", companyTimeZone,
				"companyId", companyId)
			return err
		}
		workflow.Sleep(ctx, time.Duration(rand.Int32N(100))*time.Millisecond)
	}
	return nil
}

func (l *AgentProfileLogic) AgentProfileDailyProductHandler(ctx workflow.Context, companyTimezone string, companyId int64) error {
	logger := workflow.GetLogger(ctx)
	activityOptions := workflow.ActivityOptions{
		ScheduleToCloseTimeout: 10 * time.Minute,
		StartToCloseTimeout:    5 * time.Minute,
		RetryPolicy:            temporal.DefaultRetryPolicy(),
	}
	ctx = workflow.WithActivityOptions(ctx, activityOptions)

	logger.Info("AgentProfileDailyProductHandler",
		"companyTimezone", companyTimezone,
		"companyId", companyId,
	)

	tz, err := time.LoadLocation(companyTimezone)

	if err != nil {
		logger.Error("LoadLocation error", "error", err.Error())
		return nil
	}

	// 根据公司时区获取当前时间（workflow 中必须使用 workflow.Now 以确保确定性）
	now := workflow.Now(ctx).In(tz)

	// 获取统计日期
	statDate := now.Format(base.YearMonthDayFormat)

	logger.Info("AgentProfileDailyProductHandler statDate", "statDate", statDate)

	// 通过 Activity 执行 RPC 调用生成代理利润每日数据
	var resp *reports.GenDailyAgentProfileDetailResponse
	err = workflow.ExecuteActivity(ctx, l.GenDailyAgentProfileDetailActivity, companyId, statDate).Get(ctx, &resp)

	logger.Info("AgentProfileDailyProductHandler GenDailyAgentProfileDetail:", "response", resp, "error", err)
	if err != nil {
		logger.Error("AgentProfileDailyProductHandler GenDailyAgentProfileDetail error", "error", err.Error())
		return err
	}
	if resp != nil && resp.BaseResp != nil && resp.BaseResp.Code != svcErr.Success {
		logger.Error("AgentProfileDailyProductHandler GenDailyAgentProfileDetail error", "error", resp.BaseResp.Message)
		return errors.New(resp.BaseResp.Message)
	}

	return nil
}

// GenDailyAgentProfileDetailActivity 执行 RPC 调用生成代理利润每日数据的 Activity
func (l *AgentProfileLogic) GenDailyAgentProfileDetailActivity(ctx context.Context, companyId int64, statDate string) (*reports.GenDailyAgentProfileDetailResponse, error) {
	logx.WithContext(ctx).Infof("GenDailyAgentProfileDetailActivity start companyId(%d) statDate(%s)", companyId, statDate)

	resp, err := l.svcCtx.RpcCli.ReportRpcClient().GenDailyAgentProfileDetail(ctx, &reports.GenDailyAgentProfileDetailRequest{
		CompanyId: companyId,
		StatDate:  statDate,
	})

	if err != nil {
		logx.WithContext(ctx).Errorf("GenDailyAgentProfileDetailActivity RPC error companyId(%d) statDate(%s) error(%+v)", companyId, statDate, err)
		return nil, err
	}

	if resp == nil || resp.BaseResp == nil {
		logx.WithContext(ctx).Errorf("GenDailyAgentProfileDetailActivity invalid response companyId(%d) statDate(%s)", companyId, statDate)
		return nil, errors.New("invalid response")
	}

	if resp.BaseResp.Code != svcErr.Success {
		logx.WithContext(ctx).Errorf("GenDailyAgentProfileDetailActivity code error companyId(%d) statDate(%s) code(%d) message(%s)",
			companyId, statDate, resp.BaseResp.Code, resp.BaseResp.Message)
		return resp, errors.New(resp.BaseResp.Message)
	}

	logx.WithContext(ctx).Infof("GenDailyAgentProfileDetailActivity success companyId(%d) statDate(%s)", companyId, statDate)
	return resp, nil
}
