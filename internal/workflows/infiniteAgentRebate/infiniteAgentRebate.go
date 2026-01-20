package infiniteAgentRebate

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"

	"git.168tzi.com/cash/common/protocol/cashFlow"
	"git.168tzi.com/cash/common/protocol/system"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/common/trace"
	"git.168tzi.com/cash/cronjob/base"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"git.168tzi.com/cash/cronjob/internal/workflows/temporal"
	"github.com/bytedance/gopkg/util/logger"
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

		err := workflow.ExecuteChildWorkflow(ctx, l.InfiniteAgentRebateHandler, companyTimeZone, companyId).Get(ctx, nil)
		if err != nil {
			logger.Error("InfiniteAgentRebateHandler error",
				"error", err,
				"timezone", companyTimeZone,
				"companyId", companyId)
			return err
		}
		workflow.Sleep(ctx, time.Duration(rand.Int32N(100))*time.Millisecond)
	}
	return nil
}

func (l *InfiniteAgentRebateLogic) InfiniteAgentRebateHandler(ctx workflow.Context, companyTimezone string, companyId int64) error {
	logger := workflow.GetLogger(ctx)
	// ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())
	logger.Info("InfiniteAgentRebateHandler",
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

	// 获取当前日期
	currentDate := now.Format(base.YearMonthDayFormat)

	// 获取公司配置的无限代发放时间，对比任务执行时间是不是大于等于发放时间
	dispatchTime, companyOtherInfo, err := l.getCompanyInfiniteAgentDispatchConfig(companyId)
	logger.Info("InfiniteAgentRebateHandler getCompanyInfiniteAgentDispatchConfig", "dispatchTime", dispatchTime, "companyOtherInfo", companyOtherInfo, "error", err)
	if err != nil || dispatchTime == 0 || companyOtherInfo == nil {
		return errors.New("getCompanyInfiniteAgentDispatchConfig error")
	}
	// 判断当前时间是否大于等于发放时间
	if now.UnixMilli() < dispatchTime {
		// 未到达发放时间，直接返回
		logger.Info("InfiniteAgentRebateHandler now < dispatchTime", "currentDate", currentDate, "dispatchTime", dispatchTime, "now", now, "now.UnixMilli()", now.UnixMilli(), "dispatchTime", dispatchTime, "dispatchTime.UnixMilli()", dispatchTime.UnixMilli())
		return nil
	}
	// 到达发放时间，开始发放无限代返利
	logger.Info("InfiniteAgentRebateHandler now >= dispatchTime", "currentDate", currentDate, "dispatchTime", dispatchTime, "now", now, "now.UnixMilli()", now.UnixMilli(), "dispatchTime", dispatchTime, "dispatchTime.UnixMilli()", dispatchTime.UnixMilli())

	// 获取 待派发明细(分页获取)
	resp, err := l.svcCtx.RpcCli.CashFlowRpcClient().ListInfiniteAgentRebateDetail(l.ctx, &cashFlow.ListInfiniteAgentRebateDetailRequest{
		CompanyId: companyId,
		Page: &cashFlow.Page{
			PageNo:   1,
			PageSize: 100,
		},
	})

	logger.Info("InfiniteAgentRebateHandler ListInfiniteAgentRebateDetail:", "response", resp, "error", err)
	if err != nil {
		logger.Error("InfiniteAgentRebateHandler ListInfiniteAgentRebateDetail error", "error", err.Error())
		return err
	}
	if resp.BaseResp.Code != svcErr.Success {
		logger.Error("InfiniteAgentRebateHandler ListInfiniteAgentRebateDetail error", "error", resp.BaseResp.Message)
		return errors.New(resp.BaseResp.Message)
	}

	// 遍历待派发明细，发放返佣
	for _, detail := range resp.List {
		logger.Info("InfiniteAgentRebateHandler ListInfiniteAgentRebateDetail detail", "detail", detail)
		// 组装 幂等key companyId_agentId_currency_batchNo
		uniqueKey := fmt.Sprintf("%d_%d_%s_%s", companyId, detail.AgentId, detail.Currency, detail.BatchNo)
		// 调用 发放rpc接口

		// 这一批发发放完成后，修改待派发明细状态为已派发

	}

	return nil
}

// 获取无限代 发放配置
func (l *InfiniteAgentRebateLogic) getCompanyInfiniteAgentDispatchConfig(companyId int64) (dispatchTime int64, config *system.CompanyOtherInfo, err error) {

	resp, err := l.svcCtx.RpcCli.SystemRpcClient().GetCompanyOtherInfo(l.ctx, &system.GetCompanyOtherInfoRequest{
		UserId: companyId,
	})
	logger.Infof("getCompanyInfiniteAgentDispatchConfig GetCompanyOtherInfo companyId(%+v, resp(%+v), err(%+v)", companyId, resp, err)

	if err == nil && resp != nil && resp.BaseResp != nil && resp.BaseResp.Code != 0 && resp.CompanyOtherInfo != nil &&
		resp.CompanyOtherInfo.InfiniteAgentSettlementMode != 0 {
		// 结算模式 1=实时 2=指定时间 3=时间周期 4=手动
		if resp.CompanyOtherInfo.InfiniteAgentSettlementMode == 1 { //实时
			return 0, resp.CompanyOtherInfo, errors.New("infinite agent settlement mode is 1")
		} else if resp.CompanyOtherInfo.InfiniteAgentSettlementMode == 2 { // 指定时间
			// 根据公司timezone，加上 指定时间，计算真实的发放时间
			dispatchTime, err := l.CalcDispatchTime(resp.CompanyOtherInfo.Timezone, resp.CompanyOtherInfo.InfiniteAgentFixedTime)
			if err != nil {
				logger.Errorf("getCompanyInfiniteAgentDispatchConfig CalcDispatchTime err(%+v)", err)
				return 0, resp.CompanyOtherInfo, err
			}

			return dispatchTime, resp.CompanyOtherInfo, nil // 返回时间戳
		}
	}

	return 0, nil, err
}

func (l *InfiniteAgentRebateLogic) CalcDispatchTime(tz, offset string) (int64, error) {
	parts := strings.Split(offset, ":")
	if len(parts) != 2 {
		return 0, fmt.Errorf("invalid offset format, want HH:MM")
	}
	h, _ := strconv.Atoi(parts[0])
	m, _ := strconv.Atoi(parts[1])
	// 加载时区
	loc, err := time.LoadLocation(tz)
	if err != nil {
		return 0, err
	}

	// 当前本地时区时间
	now := time.Now().In(loc)

	// 取第二天日期
	tomorrow := now.AddDate(0, 0, 1)

	// 构造“第二天的 offset 时刻”
	target := time.Date(
		tomorrow.Year(), tomorrow.Month(), tomorrow.Day(),
		h, m, 0, 0,
		loc,
	)

	return target.UnixMilli(), nil
}
