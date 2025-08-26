package bankType

import (
	"fmt"
	"time"

	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/cronjob/internal/workflows/temporal"
	"github.com/shopspring/decimal"
	"github.com/zeromicro/go-zero/core/logx"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
)

// StartAutoClassifyWorkflow 注册每天 06:30（公司时区）执行的调度（由外部按时区多次调用）
func (l *logic) StartAutoClassifyWorkflow(timezone string) error {
	id := fmt.Sprintf("%s-%s", AutoClassifyWorkflowQueue, timezone)
	options := client.ScheduleOptions{
		ID: id,
		Spec: client.ScheduleSpec{
			CronExpressions: []string{l.svcCtx.Config.CronjobInterval.BankTypeAutoClassifyInterval},
			TimeZoneName:    timezone,
		},
		Action: &client.ScheduleWorkflowAction{
			TaskQueue:                AutoClassifyWorkflowQueue,
			Workflow:                 l.AutoClassifyWorkflow,
			ID:                       fmt.Sprintf("%s-%d", AutoClassifyWorkflowQueue, l.now),
			Args:                     []interface{}{timezone},
			WorkflowExecutionTimeout: time.Minute * 60,
			WorkflowTaskTimeout:      time.Minute * 5,
			RetryPolicy:              temporal.DefaultRetryPolicy(),
		},
	}
	err := l.Upsert(options, id)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("Unable to start AutoClassifyWorkflow err(%+v)", err)
	}
	return err
}

// AutoClassifyWorkflow 主流程：按公司分批处理
func (l *logic) AutoClassifyWorkflow(ctx workflow.Context, timezone string) error {
	logger := workflow.GetLogger(ctx)
	logger.Info("AutoClassifyWorkflow start", "tz", timezone)
	defer logger.Info("AutoClassifyWorkflow end", "tz", timezone)
	l.dayStart = l.dayStartTime(timezone, workflow.Now(ctx))
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())
	ctx = workflow.WithChildOptions(ctx, temporal.DefaultChildWorkflowOptions())

	var companies []*users.CompanyElementInfo
	if err := workflow.ExecuteActivity(ctx, l.ListCompaniesActivity, timezone).Get(ctx, &companies); err != nil {
		return err
	}
	ch := workflow.NewChannel(ctx)
	for _, c := range companies {
		comp := c
		workflow.Go(ctx, func(ctx workflow.Context) {
			defer ch.Send(ctx, nil)
			currency := comp.Company.User.DefaultCurrency
			// 子工作流：先代理，再会员（保持业务顺序）
			if err := workflow.ExecuteChildWorkflow(ctx, l.AgentAutoClassifyChild, comp.Company, currency).Get(ctx, nil); err != nil {
				return
			}
			if err := workflow.ExecuteChildWorkflow(ctx, l.MemberAutoClassifyChild, comp.Company, currency).Get(ctx, nil); err != nil {
				return
			}
		})
	}
	for range companies {
		ch.Receive(ctx, nil)
	}
	return nil
}

const (
	pageSize = int32(500)
	period   = 180 * 24 * 60 * 60 * 1000 // 180天的毫秒数
)

// AgentAutoClassifyChild 代理子工作流
func (l *logic) AgentAutoClassifyChild(ctx workflow.Context, company *users.Company, currency string) error {
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())
	// list agent auto maps
	var agentAutoMaps []*userGroup.AgentBankTypeAutoMap
	if err := workflow.ExecuteActivity(ctx, l.ListAgentAutoMapsActivity, company.User.Id).Get(ctx, &agentAutoMaps); err != nil {
		return err
	}
	// list agent auto strategies
	var agentStrategies []*userGroup.AgentBankTypeAutoStrategy
	if err := workflow.ExecuteActivity(ctx, l.ListAgentAutoStrategiesActivity, company.User.Id).Get(ctx, &agentStrategies); err != nil {
		return err
	}
	// build agent map
	agentUpgradeMap := l.BuildAgentUpgradeMapActivity(agentAutoMaps)
	agentDowngradeMap := l.BuildAgentDowngradeMapActivity(agentStrategies)
	// list agent bank types
	page := int32(1)
	for {
		var items []*userGroup.AgentBankTypeWithConfig
		if err := workflow.ExecuteActivity(ctx, l.ListAgentBankTypePageActivity, company.User.Id, page, pageSize).Get(ctx, &items); err != nil {
			return err
		}
		if len(items) == 0 {
			break
		}
		// map key为startDate,endDate，value为userId
		amountAddMap := make(map[[2]int64][]int64)
		amountSubMap := make(map[[2]int64][]int64)
		for _, it := range items {
			if it.AgentBankType.RollingLastCalcDate == 0 { // 初始化
				key := [2]int64{l.dayStart - period, l.dayStart}
				amountAddMap[key] = append(amountAddMap[key], it.AgentBankType.UserId)
			} else { // 增量
				key := [2]int64{it.AgentBankType.RollingLastCalcDate, l.dayStart}
				amountAddMap[key] = append(amountAddMap[key], it.AgentBankType.UserId)
				diff := l.dayStart - it.AgentBankType.RollingLastCalcDate
				start := it.AgentBankType.RollingLastCalcDate - period
				end := start + diff
				if end > it.AgentBankType.CreateTime { // 减量
					subKey := [2]int64{start, end}
					amountSubMap[subKey] = append(amountSubMap[subKey], it.AgentBankType.UserId)
				}
			}
		}

		if int32(len(items)) < pageSize {
			break
		}
		page++
	}
	return nil
}

// MemberAutoClassifyChild 会员子工作流
func (l *logic) MemberAutoClassifyChild(ctx workflow.Context, company *users.Company, currency string) error {
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())
	// list member auto maps
	var memberAutoMaps []*userGroup.MemberBankTypeAutoMap
	if err := workflow.ExecuteActivity(ctx, l.ListMemberAutoMapsActivity, company.User.Id).Get(ctx, &memberAutoMaps); err != nil {
		return err
	}
	// list member auto strategies
	var memberStrategies []*userGroup.MemberBankTypeAutoStrategy
	if err := workflow.ExecuteActivity(ctx, l.ListMemberAutoStrategiesActivity, company.User.Id).Get(ctx, &memberStrategies); err != nil {
		return err
	}
	// build member map
	memberUpgradeMap := l.BuildMemberUpgradeMapActivity(memberAutoMaps)
	memberDowngradeMap := l.BuildMemberDowngradeMapActivity(memberStrategies)
	// list member bank types
	page := int32(1)
	for {
		var items []*userGroup.MemberBankTypeWithConfig
		if err := workflow.ExecuteActivity(ctx, l.ListMemberBankTypePageActivity, company.User.Id, page, pageSize).Get(ctx, &items); err != nil {
			return err
		}
		if len(items) == 0 {
			break
		}
		// map key为startDate,endDate，value为userId
		amountAddMap := make(map[[2]int64][]int64)
		amountSubMap := make(map[[2]int64][]int64)
		for _, it := range items {
			if it.MemberBankType.RollingLastCalcDate == 0 { // 初始化
				key := [2]int64{l.dayStart - period, l.dayStart}
				amountAddMap[key] = append(amountAddMap[key], it.MemberBankType.UserId)
			} else { // 增量
				key := [2]int64{it.MemberBankType.RollingLastCalcDate, l.dayStart}
				amountAddMap[key] = append(amountAddMap[key], it.MemberBankType.UserId)
				diff := l.dayStart - it.MemberBankType.RollingLastCalcDate
				start := it.MemberBankType.RollingLastCalcDate - period
				end := start + diff
				if end > it.MemberBankType.CreateTime { // 减量
					subKey := [2]int64{start, end}
					amountSubMap[subKey] = append(amountSubMap[subKey], it.MemberBankType.UserId)
				}
			}
		}
		if int32(len(items)) < pageSize {
			break
		}
		page++
	}
	return nil
}

// 提取ID帮助
func extractIdsAgent(list []*userGroup.AgentBankTypeWithConfig) []int64 {
	ids := make([]int64, 0, len(list))
	for _, v := range list {
		ids = append(ids, v.AgentBankType.UserId)
	}
	return ids
}
func extractIdsMember(list []*userGroup.MemberBankTypeWithConfig) []int64 {
	ids := make([]int64, 0, len(list))
	for _, v := range list {
		ids = append(ids, v.MemberBankType.UserId)
	}
	return ids
}
