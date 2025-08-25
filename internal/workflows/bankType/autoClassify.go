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
			if it.AgentBankType.RollingLastCalcDate == 0 {
				key := [2]int64{l.dayStart - period, l.dayStart}
				amountAddMap[key] = append(amountAddMap[key], it.AgentBankType.UserId)
			} else {
				key := [2]int64{it.AgentBankType.RollingLastCalcDate, l.dayStart}
				amountAddMap[key] = append(amountAddMap[key], it.AgentBankType.UserId)
			}
		}
		// 开始时间、181天前
		dayStart := l.dayStart - 24*60*60*1000
		day181 := l.dayStart - period
		if len(amountAddMap) > 0 {
			var totals map[int64]decimal.Decimal
			_ = workflow.ExecuteActivity(ctx, l.SumDepositRangeActivity, amountAddMap, currency, l.dayStart-period, l.dayStart).Get(ctx, &totals)
			_ = workflow.ExecuteActivity(ctx, l.PersistRollingInitActivity, int32(users.UserType_UserTypeAgent), company.User.Id, totals, dayStart).Get(ctx, nil)
		}
		if len(amountSubMap) > 0 {
			var delta map[int64]decimal.Decimal
			_ = workflow.ExecuteActivity(ctx, l.BatchSumDepositDeltaActivity, company.User.Id, amountSubMap, currency, dayStart, day181).Get(ctx, &delta)
			_ = workflow.ExecuteActivity(ctx, l.PersistRollingWindowActivity, int32(users.UserType_UserTypeAgent), company.User.Id, delta, dayStart).Get(ctx, nil)
		}
		if len(amountAddMap) > 0 {
			var y map[int64]decimal.Decimal
			_ = workflow.ExecuteActivity(ctx, l.SumDepositRangeActivity, amountAddMap, currency, dayStart, l.dayStart).Get(ctx, &y)
			_ = workflow.ExecuteActivity(ctx, l.PersistRollingWindowActivity, int32(users.UserType_UserTypeAgent), company.User.Id, y, dayStart).Get(ctx, nil)
		}
		_ = workflow.ExecuteActivity(ctx, l.ClassifyUsersActivity, int32(users.UserType_UserTypeAgent), company.User.Id, extractIdsAgent(items)).Get(ctx, nil)
		if int32(len(items)) < pageSize {
			break
		}
		page++
	}
	return nil
}

// MemberAutoClassifyChild 会员子工作流
func (l *logic) MemberAutoClassifyChild(ctx workflow.Context, company *users.Company, currency string) error {
	l.now = l.nowTime(company.CompanyExtra.Timezone, workflow.Now(ctx))
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())
	page := int32(1)
	for {
		var items []*userGroup.MemberBankTypeWithConfig
		if err := workflow.ExecuteActivity(ctx, l.ListMemberBankTypePageActivity, company.User.Id, page, pageSize).Get(ctx, &items); err != nil {
			return err
		}
		if len(items) == 0 {
			break
		}
		idsInit, idsFull, idsShort := make([]int64, 0, len(items)), make([]int64, 0, len(items)), make([]int64, 0, len(items))
		for _, it := range items {
			if it.MemberBankType.RollingLastCalcDate == 0 {
				idsInit = append(idsInit, it.MemberBankType.UserId)
				continue
			}
			if it.MemberBankType.RollingLastCalcDate <= l.now-180*24*60*60*1000 {
				idsFull = append(idsFull, it.MemberBankType.UserId)
			} else {
				idsShort = append(idsShort, it.MemberBankType.UserId)
			}
		}
		dayStart := l.now - 24*60*60*1000
		day181 := l.now - 181*24*60*60*1000
		if len(idsInit) > 0 {
			var totals map[int64]decimal.Decimal
			_ = workflow.ExecuteActivity(ctx, l.SumDepositRangeActivity, idsInit, currency, l.now-180*24*60*60*1000, l.now).Get(ctx, &totals)
			_ = workflow.ExecuteActivity(ctx, l.PersistRollingInitActivity, int32(users.UserType_UserTypeMember), company.User.Id, totals, dayStart).Get(ctx, nil)
		}
		if len(idsFull) > 0 {
			var delta map[int64]decimal.Decimal
			_ = workflow.ExecuteActivity(ctx, l.BatchSumDepositDeltaActivity, company.User.Id, idsFull, currency, dayStart, day181).Get(ctx, &delta)
			_ = workflow.ExecuteActivity(ctx, l.PersistRollingWindowActivity, int32(users.UserType_UserTypeMember), company.User.Id, delta, dayStart).Get(ctx, nil)
		}
		if len(idsShort) > 0 {
			var y map[int64]decimal.Decimal
			_ = workflow.ExecuteActivity(ctx, l.SumDepositRangeActivity, idsShort, currency, dayStart, l.now).Get(ctx, &y)
			_ = workflow.ExecuteActivity(ctx, l.PersistRollingWindowActivity, int32(users.UserType_UserTypeMember), company.User.Id, y, dayStart).Get(ctx, nil)
		}
		_ = workflow.ExecuteActivity(ctx, l.ClassifyUsersActivity, int32(users.UserType_UserTypeMember), company.User.Id, extractIdsMember(items)).Get(ctx, nil)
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
