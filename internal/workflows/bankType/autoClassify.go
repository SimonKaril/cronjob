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

type timeRange = [2]int64

// AgentAutoClassifyChild 代理子工作流
func (l *logic) AgentAutoClassifyChild(ctx workflow.Context, company *users.Company, currency string) error {
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())
	// list agent auto maps
	var agentAutoMaps []*userGroup.AgentBankTypeAutoMap
	if err := workflow.ExecuteActivity(ctx, l.ListAgentAutoMapsActivity, company.User.Id).Get(ctx, &agentAutoMaps); err != nil {
		return err
	}
	if len(agentAutoMaps) == 0 {
		return nil
	}
	// list agent auto strategies
	var agentStrategies []*userGroup.AgentBankTypeAutoStrategy
	if err := workflow.ExecuteActivity(ctx, l.ListAgentAutoStrategiesActivity, company.User.Id).Get(ctx, &agentStrategies); err != nil {
		return err
	}
	if len(agentStrategies) == 0 {
		return nil
	}
	// build agent map
	agentUpgradeMap := buildAgentUpgradeMap(agentAutoMaps)
	agentDowngradeMap := buildAgentDowngradeMap(agentStrategies)
	// build classify rule
	upgradeRules, downgradeRules := buildClassifyRule(agentUpgradeMap, agentDowngradeMap)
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
		userInfoMap, amountAddMap, amountSubMap := buildUserInfoAgent(items, l.dayStart)
		if err := l.accumulateAmounts(ctx, currency, amountAddMap, amountSubMap, userInfoMap); err != nil {
			return err
		}
		if err := workflow.ExecuteActivity(ctx, l.ClassifyAndPersistActivity, upgradeRules, downgradeRules, userInfoMap).Get(ctx, nil); err != nil {
			return err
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
	if len(memberAutoMaps) == 0 {
		return nil
	}
	// list member auto strategies
	var memberStrategies []*userGroup.MemberBankTypeAutoStrategy
	if err := workflow.ExecuteActivity(ctx, l.ListMemberAutoStrategiesActivity, company.User.Id).Get(ctx, &memberStrategies); err != nil {
		return err
	}
	if len(memberStrategies) == 0 {
		return nil
	}
	// build member map
	memberUpgradeMap := buildMemberUpgradeMap(memberAutoMaps)
	memberDowngradeMap := buildMemberDowngradeMap(memberStrategies)
	// build classify rule
	upgradeRules, downgradeRules := buildClassifyRule(memberUpgradeMap, memberDowngradeMap)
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
		userInfoMap, amountAddMap, amountSubMap := buildUserInfoMember(items, l.dayStart)
		if err := l.accumulateAmounts(ctx, currency, amountAddMap, amountSubMap, userInfoMap); err != nil {
			return err
		}
		if err := workflow.ExecuteActivity(ctx, l.ClassifyAndPersistActivity, upgradeRules, downgradeRules, userInfoMap).Get(ctx, nil); err != nil {
			return err
		}
		if int32(len(items)) < pageSize {
			break
		}
		page++
	}
	return nil
}

// buildMemberUpgradeMap 基于 AutoMap 构造：source(key)->候选目标(取strategy_order最小者)
func buildMemberUpgradeMap(items []*userGroup.MemberBankTypeAutoMap) map[ClassifyMapKey]ClassifyMapItem {
	m := make(map[ClassifyMapKey]ClassifyMapItem)
	for _, it := range items {
		key := ClassifyMapKey{SourceConfigId: it.SourceConfigId, SourceType: it.SourceType}
		if old, ok := m[key]; !ok || it.StrategyOrder < old.StrategyOrder {
			newItem := ClassifyMapItem{
				TargetConfigId:  it.TargetConfigId,
				TargetType:      it.TargetType,
				ThresholdAmount: decimal.RequireFromString(it.ThresholdAmount),
				StrategyOrder:   it.StrategyOrder,
			}
			m[key] = newItem
		}
	}
	return m
}

// buildAgentUpgradeMap 基于 AutoMap 构造：source(key)->候选目标(取strategy_order最小者)
func buildAgentUpgradeMap(items []*userGroup.AgentBankTypeAutoMap) map[ClassifyMapKey]ClassifyMapItem {
	m := make(map[ClassifyMapKey]ClassifyMapItem)
	for _, it := range items {
		key := ClassifyMapKey{SourceConfigId: it.SourceConfigId, SourceType: it.SourceType}
		if old, ok := m[key]; !ok || it.StrategyOrder < old.StrategyOrder {
			newItem := ClassifyMapItem{
				TargetConfigId:  it.TargetConfigId,
				TargetType:      it.TargetType,
				ThresholdAmount: decimal.RequireFromString(it.ThresholdAmount),
				StrategyOrder:   it.StrategyOrder,
			}
			m[key] = newItem
		}
	}
	return m
}

// buildMemberDowngradeMap 基于策略构造：source(key)->候选目标(取strategy_order最小者)
// 需要采用双循环
func buildMemberDowngradeMap(strats []*userGroup.MemberBankTypeAutoStrategy) map[ClassifyMapKey]ClassifyMapItem {
	m := make(map[ClassifyMapKey]ClassifyMapItem)
	// 先构造基础索引
	for _, s := range strats {
		if s == nil {
			continue
		}
		key := ClassifyMapKey{SourceConfigId: s.TargetConfigId, SourceType: s.TargetType}
		if _, ok := m[key]; !ok || s.StrategyOrder < m[key].StrategyOrder {
			m[key] = ClassifyMapItem{
				TargetConfigId:  s.TargetConfigId,
				TargetType:      s.TargetType,
				ThresholdAmount: decimal.RequireFromString(s.ThresholdAmount),
				StrategyOrder:   s.StrategyOrder,
			}
		}
		// 找前一个策略（降级）
		for _, ts := range strats {
			if ts == nil || ts.Status != userGroup.BankTypeStatus_BankTypeEnabled || ts.TargetConfigId != s.TargetConfigId {
				continue
			}
			if ts.StrategyOrder == m[key].StrategyOrder-1 {
				item := ClassifyMapItem{
					TargetConfigId:  ts.TargetConfigId,
					TargetType:      ts.TargetType,
					ThresholdAmount: m[key].ThresholdAmount,
					StrategyOrder:   ts.StrategyOrder,
				}
				m[key] = item
				break
			}
		}
	}
	return m
}

// buildAgentDowngradeMap 同上（代理）
func buildAgentDowngradeMap(strats []*userGroup.AgentBankTypeAutoStrategy) map[ClassifyMapKey]ClassifyMapItem {
	m := make(map[ClassifyMapKey]ClassifyMapItem)
	// 先构造基础索引
	for _, s := range strats {
		if s == nil {
			continue
		}
		key := ClassifyMapKey{SourceConfigId: s.TargetConfigId, SourceType: s.TargetType}
		if _, ok := m[key]; !ok || s.StrategyOrder < m[key].StrategyOrder {
			m[key] = ClassifyMapItem{
				TargetConfigId:  s.TargetConfigId,
				TargetType:      s.TargetType,
				ThresholdAmount: decimal.RequireFromString(s.ThresholdAmount),
				StrategyOrder:   s.StrategyOrder,
			}
		}
		// 找前一个策略（降级）
		for _, ts := range strats {
			if ts == nil || ts.Status != userGroup.BankTypeStatus_BankTypeEnabled || ts.TargetConfigId != s.TargetConfigId {
				continue
			}
			if ts.StrategyOrder == m[key].StrategyOrder-1 {
				item := ClassifyMapItem{
					TargetConfigId:  ts.TargetConfigId,
					TargetType:      ts.TargetType,
					ThresholdAmount: m[key].ThresholdAmount,
					StrategyOrder:   ts.StrategyOrder,
				}
				m[key] = item
				break
			}
		}
	}
	return m
}

func buildClassifyRule(upgradeMap map[ClassifyMapKey]ClassifyMapItem, downgradeMap map[ClassifyMapKey]ClassifyMapItem) ([]ClassifyRule, []ClassifyRule) {
	upgradeRules := make([]ClassifyRule, 0, len(upgradeMap))
	for k, v := range upgradeMap {
		upgradeRules = append(upgradeRules, ClassifyRule{Key: k, Item: v})
	}
	downgradeRules := make([]ClassifyRule, 0, len(downgradeMap))
	for k, v := range downgradeMap {
		downgradeRules = append(downgradeRules, ClassifyRule{Key: k, Item: v})
	}
	return upgradeRules, downgradeRules
}

// buildUserInfoAgent 构造用户基线与滑动窗口
func buildUserInfoAgent(items []*userGroup.AgentBankTypeWithConfig, dayStart int64) (map[int64]userInfo, map[timeRange][]int64, map[timeRange][]int64) {
	amountAddMap, amountSubMap := make(map[timeRange][]int64), make(map[timeRange][]int64)
	userInfoMap := make(map[int64]userInfo)
	for _, it := range items {
		userInfoMap[it.AgentBankType.UserId] = userInfo{
			userId:               it.AgentBankType.UserId,
			RollingDepositAmount: decimal.RequireFromString(it.AgentBankType.RollingDepositAmount),
			lastCalcDate:         dayStart,
			userType:             int32(users.UserType_UserTypeAgent),
			currentConfigId:      it.AgentBankType.CurrentConfigId,
			currentConfigType:    it.AgentBankType.CurrentType,
			targetConfigId:       it.AgentBankType.CurrentConfigId,
			targetConfigType:     it.AgentBankType.CurrentType,
			assignSource:         int32(userGroup.BankTypeAssignSource_BankTypeAssignSourceSystem),
		}
		if it.AgentBankType.RollingLastCalcDate == 0 { // 初始化
			key := timeRange{dayStart - period, dayStart}
			amountAddMap[key] = append(amountAddMap[key], it.AgentBankType.UserId)
		} else { // 增量
			key := timeRange{it.AgentBankType.RollingLastCalcDate, dayStart}
			amountAddMap[key] = append(amountAddMap[key], it.AgentBankType.UserId)
			diff := dayStart - it.AgentBankType.RollingLastCalcDate
			start := it.AgentBankType.RollingLastCalcDate - period
			end := start + diff
			if end > it.AgentBankType.CreateTime { // 减量
				subKey := timeRange{start, end}
				amountSubMap[subKey] = append(amountSubMap[subKey], it.AgentBankType.UserId)
			}
		}
	}
	return userInfoMap, amountAddMap, amountSubMap
}

// buildUserInfoMember 构造用户基线与滑动窗口
func buildUserInfoMember(items []*userGroup.MemberBankTypeWithConfig, dayStart int64) (map[int64]userInfo, map[timeRange][]int64, map[timeRange][]int64) {
	amountAddMap, amountSubMap := make(map[timeRange][]int64), make(map[timeRange][]int64)
	userInfoMap := make(map[int64]userInfo)
	for _, it := range items {
		userInfoMap[it.MemberBankType.UserId] = userInfo{
			userId:               it.MemberBankType.UserId,
			RollingDepositAmount: decimal.RequireFromString(it.MemberBankType.RollingDepositAmount),
			lastCalcDate:         dayStart,
			userType:             int32(users.UserType_UserTypeMember),
			currentConfigId:      it.MemberBankType.CurrentConfigId,
			currentConfigType:    it.MemberBankType.CurrentType,
			targetConfigId:       it.MemberBankType.CurrentConfigId,
			targetConfigType:     it.MemberBankType.CurrentType,
			assignSource:         int32(userGroup.BankTypeAssignSource_BankTypeAssignSourceSystem),
		}
		if it.MemberBankType.RollingLastCalcDate == 0 { // 初始化
			key := timeRange{dayStart - period, dayStart}
			amountAddMap[key] = append(amountAddMap[key], it.MemberBankType.UserId)
		} else { // 增量
			key := timeRange{it.MemberBankType.RollingLastCalcDate, dayStart}
			amountAddMap[key] = append(amountAddMap[key], it.MemberBankType.UserId)
			diff := dayStart - it.MemberBankType.RollingLastCalcDate
			start := it.MemberBankType.RollingLastCalcDate - period
			end := start + diff
			if end > it.MemberBankType.CreateTime { // 减量
				subKey := timeRange{start, end}
				amountSubMap[subKey] = append(amountSubMap[subKey], it.MemberBankType.UserId)
			}
		}
	}
	return userInfoMap, amountAddMap, amountSubMap
}

// accumulateAmounts 汇总增量/减量到用户基线
func (l *logic) accumulateAmounts(ctx workflow.Context, currency string, amountAddMap map[timeRange][]int64, amountSubMap map[timeRange][]int64, userInfoMap map[int64]userInfo) error {
	for key, ids := range amountAddMap {
		var amt map[int64]decimal.Decimal
		if err := workflow.ExecuteActivity(ctx, l.SumDepositRangeActivity, ids, currency, key[0], key[1]).Get(ctx, &amt); err != nil {
			return err
		}
		for uid, v := range amt {
			info := userInfoMap[uid]
			info.RollingDepositAmount = info.RollingDepositAmount.Add(v)
			userInfoMap[uid] = info
		}
	}
	for key, ids := range amountSubMap {
		var amt map[int64]decimal.Decimal
		if err := workflow.ExecuteActivity(ctx, l.SumDepositRangeActivity, ids, currency, key[0], key[1]).Get(ctx, &amt); err != nil {
			return err
		}
		for uid, v := range amt {
			info := userInfoMap[uid]
			info.RollingDepositAmount = info.RollingDepositAmount.Sub(v)
			userInfoMap[uid] = info
		}
	}
	return nil
}
