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
	logger.Info("InfiniteAgentRebate GetCompanyList 222", "len(companyInfoList.ElementList):", len(companyInfoList.ElementList), "error", err)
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
		logger.Info("InfiniteAgentRebate InfiniteAgentRebateHandler", "companyTimeZone", companyTimeZone, "companyId", companyId)
		cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
			WorkflowID: fmt.Sprintf("%s-%d-%d", "infiniteAgentRebate", companyId, time.Now().UnixMilli()),
		})
		err := workflow.ExecuteChildWorkflow(cctx, l.InfiniteAgentRebateHandler, companyTimeZone, companyId).Get(ctx, nil)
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

	logger.Info("InfiniteAgentRebateHandler start", "companyTimezone", companyTimezone, "companyId", companyId)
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

	logger.Info("InfiniteAgentRebateHandler currentDate", "currentDate", currentDate)

	// 获取公司配置的无限代发放时间，对比任务执行时间是不是大于等于发放时间
	dispatchTime, companyOtherInfo, err := l.getCompanyInfiniteAgentDispatchConfig(companyId)
	logger.Info("InfiniteAgentRebateHandler getCompanyInfiniteAgentDispatchConfig", "dispatchTime", dispatchTime, "companyOtherInfo", companyOtherInfo, "error", err)
	if err != nil || dispatchTime == 0 || companyOtherInfo == nil {
		logger.Error("InfiniteAgentRebateHandler getCompanyInfiniteAgentDispatchConfig error", "error", err.Error())
		return errors.New("getCompanyInfiniteAgentDispatchConfig error")
	}
	// 判断当前时间是否大于等于发放时间
	if now.UnixMilli() < dispatchTime {
		// 未到达发放时间，直接返回
		logger.Info("InfiniteAgentRebateHandler 未到达发放时间，直接返回 now < dispatchTime", "currentDate", currentDate, "dispatchTime", dispatchTime, "now", now, "now.UnixMilli()", now.UnixMilli(), "dispatchTime", dispatchTime, "companyId", companyId)
		return nil
	}
	// 到达发放时间，开始发放无限代返利
	logger.Info("InfiniteAgentRebateHandler 到达发放时间，开始发放无限代返利 now >= dispatchTime", "currentDate", currentDate, "dispatchTime", dispatchTime, "now", now, "now.UnixMilli()", now.UnixMilli(), "dispatchTime", dispatchTime, "companyId", companyId)

	// 获取 待派发明细(分页获取)

	var total int64
	var page int64
	var pageSize int64

	page = 1
	pageSize = 1
	// 需要 获取全部 根据 total 判断是否需要分页
	for {
		pageResp, err := l.svcCtx.RpcCli.CashFlowRpcClient().PageInfiniteAgentRebateSummary(l.ctx, &cashFlow.PageInfiniteAgentRebateSummaryRequest{
			CompanyId: companyId,
			BatchNo:   currentDate,
			Pagination: &cashFlow.Pagination{
				Page:     page,
				PageSize: pageSize,
			},
		})

		if err != nil {
			logger.Error("InfiniteAgentRebateHandler PageInfiniteAgentRebateSummary error", "error", err.Error())
			return err
		}
		if pageResp.BaseResp.Code != svcErr.Success {
			logger.Error("InfiniteAgentRebateHandler PageInfiniteAgentRebateSummary error", "error", pageResp.BaseResp.Message)
			return errors.New(pageResp.BaseResp.Message)
		}
		logger.Info("InfiniteAgentRebateHandler PageInfiniteAgentRebateSummary",
			"page", page,
			"pageSize", pageSize,
			"total", pageResp.Pagination.Total,
			"listLen", len(pageResp.List),
			"error", err)

		total = pageResp.Pagination.Total
		page = pageResp.Pagination.Page
		pageSize = pageResp.Pagination.PageSize

		// 如果没有数据，退出循环
		if len(pageResp.List) == 0 {
			logger.Info("InfiniteAgentRebateHandler no more data to process")
			break
		}

		// 发放返佣 - 批量处理当前页的所有明细
		rebateOrders := make([]*cashFlow.InfiniteRebateOrderRequest, 0, len(pageResp.List))
		detailMap := make(map[int]*cashFlow.InfiniteAgentRebateSummary, len(pageResp.List))

		for i, detail := range pageResp.List {
			logger.Info("InfiniteAgentRebateHandler preparing rebate order",
				"agentId", detail.AgentId,
				"memberId", detail.LinkMemberId,
				"currency", detail.Currency,
				"amount", detail.Amount)

			// 组装 幂等key companyId_agentId_memberId_currency_batchNo
			uniqueKey := fmt.Sprintf("%d_%d_%d_%s_%s",
				companyId, detail.AgentId, detail.LinkMemberId, detail.Currency, detail.DispatchBatchNo)

			rebateOrders = append(rebateOrders, &cashFlow.InfiniteRebateOrderRequest{
				CompanyId:             companyId,
				AgentId:               detail.AgentId,
				MemberId:              detail.LinkMemberId,
				Currency:              detail.Currency,
				Amount:                detail.Amount,
				MerchantUniqueOrderId: uniqueKey,
				AgentWalletType:       cashFlow.WalletType_WalletTypeBonus,
				MemberWalletType:      cashFlow.WalletType_WalletTypeCash,
			})

			// 保存明细信息，用于后续更新状态
			detailMap[i] = detail
		}

		// 批量创建返佣订单
		createResp, err := l.svcCtx.RpcCli.CashFlowRpcClient().BatchCreateInfiniteRebateOrder(l.ctx, &cashFlow.BatchCreateInfiniteRebateOrderRequest{
			List: rebateOrders,
		})

		if err != nil {
			logger.Error("InfiniteAgentRebateHandler BatchCreateInfiniteRebateOrder error",
				"error", err.Error(),
				"requestCount", len(rebateOrders))
			return fmt.Errorf("BatchCreateInfiniteRebateOrder failed: %w", err)
		}

		if createResp.BaseResp.Code != svcErr.Success {
			logger.Error("InfiniteAgentRebateHandler BatchCreateInfiniteRebateOrder error",
				"error", createResp.BaseResp.Message,
				"code", createResp.BaseResp.Code)
			return errors.New(createResp.BaseResp.Message)
		}
		logger.Info("InfiniteAgentRebateHandler BatchCreateInfiniteRebateOrder",
			"requestCount", len(rebateOrders),
			"responseCount", len(createResp.List))

		if len(createResp.List) == 0 {
			logger.Error("InfiniteAgentRebateHandler BatchCreateInfiniteRebateOrder returned empty list",
				"requestCount", len(rebateOrders))
			return errors.New("BatchCreateInfiniteRebateOrder returned empty list")
		}

		// 批量更新派发状态
		for i, createResult := range createResp.List {
			logger.Info("InfiniteAgentRebateHandler UpdateInfiniteAgentRebateDispatchStatus",
				"createResult", createResult)
			detail, exists := detailMap[i]
			if !exists {
				logger.Error("InfiniteAgentRebateHandler detail not found in map",
					"index", i,
					"transactionId", createResult.TransactionId)
				continue
			}

			updResp, updErr := l.svcCtx.RpcCli.CashFlowRpcClient().UpdateInfiniteAgentRebateDispatchStatus(l.ctx, &cashFlow.UpdateInfiniteAgentRebateDispatchStatusRequest{
				CompanyId:       companyId,
				AgentId:         detail.AgentId,
				Currency:        detail.Currency,
				BatchNo:         detail.DispatchBatchNo,
				DispatchStatus:  1,                          // 已派发
				TransactionTime: now.UnixMilli(),            // 交易时间
				TransactionId:   createResult.TransactionId, // 交易id
			})

			logger.Info("InfiniteAgentRebateHandler UpdateInfiniteAgentRebateDispatchStatus",
				"agentId", detail.AgentId,
				"memberId", detail.LinkMemberId,
				"currency", detail.Currency,
				"transactionId", createResult.TransactionId,
				"error", updErr)

			if updErr != nil {
				logger.Error("InfiniteAgentRebateHandler UpdateInfiniteAgentRebateDispatchStatus error",
					"error", updErr.Error(),
					"companyId", companyId,
					"agentId", detail.AgentId,
					"memberId", detail.LinkMemberId,
					"currency", detail.Currency,
					"batchNo", detail.DispatchBatchNo,
					"transactionId", createResult.TransactionId)
				return fmt.Errorf("UpdateInfiniteAgentRebateDispatchStatus failed: %w", updErr)
			}

			if updResp.BaseResp.Code != svcErr.Success {
				logger.Error("InfiniteAgentRebateHandler UpdateInfiniteAgentRebateDispatchStatus error",
					"error", updResp.BaseResp.Message,
					"code", updResp.BaseResp.Code,
					"transactionId", createResult.TransactionId)
				return errors.New(updResp.BaseResp.Message)
			}
		}

		// 数据获取已获取完
		if page*pageSize >= total {
			break
		}
		page++
	}

	err = workflow.Sleep(ctx, time.Duration(rand.Int32N(100))*time.Millisecond)
	if err != nil {
		logger.Error("InfiniteAgentRebateHandler Sleep Error", "error", err.Error())
		return err
	}
	return nil
}

// 获取无限代 发放配置
func (l *InfiniteAgentRebateLogic) getCompanyInfiniteAgentDispatchConfig(companyId int64) (dispatchTime int64, config *system.CompanyOtherInfo, err error) {
	resp, err := l.svcCtx.RpcCli.SystemRpcClient().GetCompanyOtherInfo(l.ctx, &system.GetCompanyOtherInfoRequest{
		UserId: companyId,
	})

	if err == nil && resp != nil && resp.BaseResp != nil && resp.BaseResp.Code != 0 && resp.CompanyOtherInfo != nil &&
		resp.CompanyOtherInfo.InfiniteAgentSettlementMode != 0 {
		// 结算模式 1=实时 2=指定时间 3=时间周期 4=手动
		if resp.CompanyOtherInfo.InfiniteAgentSettlementMode == 1 { //实时
			return 0, resp.CompanyOtherInfo, errors.New("infinite agent settlement mode is 1")
		} else if resp.CompanyOtherInfo.InfiniteAgentSettlementMode == 2 { // 指定时间
			// 根据公司timezone，加上 指定时间，计算真实的发放时间
			dispatchTime, err := l.CalcDispatchTime(resp.CompanyOtherInfo.Timezone, resp.CompanyOtherInfo.InfiniteAgentFixedTime)
			if err != nil {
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
