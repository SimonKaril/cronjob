package bankType

import (
	"fmt"
	"slices"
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
	l.now = workflow.Now(ctx).UnixMilli()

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
			if err := workflow.ExecuteChildWorkflow(ctx, l.AgentAutoClassifyChild, comp.Company, currency, int32(1)).Get(ctx, nil); err != nil {
				return
			}
			if err := workflow.ExecuteChildWorkflow(ctx, l.MemberAutoClassifyChild, comp.Company, currency, int32(1)).Get(ctx, nil); err != nil {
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
	pageSize = int32(1000)
)

type timeRange = [2]int64

// AgentAutoClassifyChild 代理子工作流
func (l *logic) AgentAutoClassifyChild(ctx workflow.Context, company *users.Company, currency string, startPage int32) error {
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
	page := startPage
	if page == 0 {
		page = 1
	}
	pagesProcessed := 0
	for {
		var items []*userGroup.AgentBankTypeWithConfig
		if err := workflow.ExecuteActivity(ctx, l.ListAgentBankTypePageActivity, company.User.Id, page, pageSize).Get(ctx, &items); err != nil {
			return err
		}
		if len(items) == 0 {
			break
		}
		params := ClassifyAndPersistAgentParams{
			UpgradeRules:   upgradeRules,
			DowngradeRules: downgradeRules,
			Items:          items,
			Currency:       currency,
		}
		if err := workflow.ExecuteActivity(ctx, l.ClassifyAndPersistAgentActivity, params).Get(ctx, nil); err != nil {
			return err
		}
		if int32(len(items)) < pageSize {
			break
		}
		page++
		pagesProcessed++
		if pagesProcessed%50 == 0 { // 每50页续传一次, 清理历史数据, 防止temporal history堆积
			return workflow.NewContinueAsNewError(ctx, l.AgentAutoClassifyChild, company, currency, page)
		}
	}
	return nil
}

// MemberAutoClassifyChild 会员子工作流
func (l *logic) MemberAutoClassifyChild(ctx workflow.Context, company *users.Company, currency string, startPage int32) error {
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
	// build member map（升级支持跨级：每个 source 对应多档目标）
	memberUpgradeMap := buildMemberUpgradeMap(memberAutoMaps)
	memberDowngradeMap := buildMemberDowngradeMap(memberStrategies)
	// build classify rule（会员升级规则为多档，降级规则不变）
	upgradeRules, downgradeRules := buildMemberClassifyRule(memberUpgradeMap, memberDowngradeMap)
	// list member bank types
	page := startPage
	if page == 0 {
		page = 1
	}
	pagesProcessed := 0
	for {
		var items []*userGroup.MemberBankTypeWithConfig
		if err := workflow.ExecuteActivity(ctx, l.ListMemberBankTypePageActivity, company.User.Id, page, pageSize).Get(ctx, &items); err != nil {
			return err
		}
		if len(items) == 0 {
			break
		}
		params := ClassifyAndPersistMemberParams{
			UpgradeRules:   upgradeRules,
			DowngradeRules: downgradeRules,
			Items:          items,
			Currency:       currency,
		}
		if err := workflow.ExecuteActivity(ctx, l.ClassifyAndPersistMemberActivity, params).Get(ctx, nil); err != nil {
			return err
		}
		if int32(len(items)) < pageSize {
			break
		}
		page++
		pagesProcessed++
		if pagesProcessed%50 == 0 { // 每50页续传一次, 清理历史数据, 防止temporal history堆积
			return workflow.NewContinueAsNewError(ctx, l.MemberAutoClassifyChild, company, currency, page)
		}
	}
	return nil
}

// buildMemberUpgradeMap 基于 AutoMap 构造：source(key)->所有可升级目标列表(按 ThresholdAmount 升序)，支持跨级升级
func buildMemberUpgradeMap(items []*userGroup.MemberBankTypeAutoMap) map[ClassifyMapKey][]ClassifyMapItem {
	m := make(map[ClassifyMapKey][]ClassifyMapItem)
	for _, it := range items {
		thresholdAmount := decimal.RequireFromString(it.ThresholdAmount)
		key := ClassifyMapKey{SourceConfigId: it.SourceConfigId, SourceType: it.SourceType}
		newItem := ClassifyMapItem{
			TargetConfigId:  it.TargetConfigId,
			TargetType:      it.TargetType,
			ThresholdAmount: thresholdAmount,
			StrategyOrder:   it.StrategyOrder,
		}
		m[key] = append(m[key], newItem)
	}
	// 按 ThresholdAmount 升序，便于在 activity 中选取金额可达的最高档
	for k := range m {
		slices.SortFunc(m[k], func(a, b ClassifyMapItem) int {
			return a.ThresholdAmount.Cmp(b.ThresholdAmount)
		})
	}
	return m
}

// buildAgentUpgradeMap 基于 AutoMap 构造：source(key)->候选目标(取strategy_order最小者)
func buildAgentUpgradeMap(items []*userGroup.AgentBankTypeAutoMap) map[ClassifyMapKey]ClassifyMapItem {
	m := make(map[ClassifyMapKey]ClassifyMapItem)
	for _, it := range items {
		thresholdAmount := decimal.RequireFromString(it.ThresholdAmount)
		key := ClassifyMapKey{SourceConfigId: it.SourceConfigId, SourceType: it.SourceType}
		if old, ok := m[key]; !ok || thresholdAmount.LessThan(old.ThresholdAmount) {
			newItem := ClassifyMapItem{
				TargetConfigId:  it.TargetConfigId,
				TargetType:      it.TargetType,
				ThresholdAmount: thresholdAmount,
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
		thresholdAmount := decimal.RequireFromString(s.ThresholdAmount)
		key := ClassifyMapKey{SourceConfigId: s.TargetConfigId, SourceType: s.TargetType}
		if _, ok := m[key]; !ok || thresholdAmount.LessThan(m[key].ThresholdAmount) {
			m[key] = ClassifyMapItem{
				TargetConfigId:  s.TargetConfigId,
				TargetType:      s.TargetType,
				ThresholdAmount: thresholdAmount,
				StrategyOrder:   s.StrategyOrder,
			}
		}
		// 找前一个策略（降级）
		// 初始化最大threshold amount
		maxThresholdAmount := decimal.Zero
		for _, ts := range strats {
			if ts == nil {
				continue
			}
			tsThresholdAmount := decimal.RequireFromString(ts.ThresholdAmount)
			if ts.Status != userGroup.BankTypeStatus_BankTypeEnabled ||
				ts.TargetConfigId == s.TargetConfigId || tsThresholdAmount.GreaterThanOrEqual(thresholdAmount) {
				continue
			}
			if tsThresholdAmount.GreaterThan(maxThresholdAmount) {
				item := ClassifyMapItem{
					TargetConfigId:  ts.TargetConfigId,
					TargetType:      ts.TargetType,
					ThresholdAmount: m[key].ThresholdAmount,
					StrategyOrder:   ts.StrategyOrder,
				}
				m[key] = item
				maxThresholdAmount = tsThresholdAmount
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
		thresholdAmount := decimal.RequireFromString(s.ThresholdAmount)
		key := ClassifyMapKey{SourceConfigId: s.TargetConfigId, SourceType: s.TargetType}
		if _, ok := m[key]; !ok || thresholdAmount.LessThan(m[key].ThresholdAmount) {
			m[key] = ClassifyMapItem{
				TargetConfigId:  s.TargetConfigId,
				TargetType:      s.TargetType,
				ThresholdAmount: thresholdAmount,
				StrategyOrder:   s.StrategyOrder,
			}
		}
		// 找前一个策略（降级）
		// 初始化最大threshold amount
		maxThresholdAmount := decimal.Zero
		for _, ts := range strats {
			if ts == nil {
				continue
			}
			tsThresholdAmount := decimal.RequireFromString(ts.ThresholdAmount)
			if ts.Status != userGroup.BankTypeStatus_BankTypeEnabled ||
				ts.TargetConfigId == s.TargetConfigId || tsThresholdAmount.GreaterThanOrEqual(thresholdAmount) {
				continue
			}
			if tsThresholdAmount.GreaterThan(maxThresholdAmount) {
				item := ClassifyMapItem{
					TargetConfigId:  ts.TargetConfigId,
					TargetType:      ts.TargetType,
					ThresholdAmount: m[key].ThresholdAmount,
					StrategyOrder:   ts.StrategyOrder,
				}
				m[key] = item
				maxThresholdAmount = tsThresholdAmount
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

// buildMemberClassifyRule 会员专用：升级为多档（同 key 多条规则），降级为单档
func buildMemberClassifyRule(upgradeMap map[ClassifyMapKey][]ClassifyMapItem, downgradeMap map[ClassifyMapKey]ClassifyMapItem) ([]ClassifyRule, []ClassifyRule) {
	upgradeRules := make([]ClassifyRule, 0)
	for k, items := range upgradeMap {
		for _, v := range items {
			upgradeRules = append(upgradeRules, ClassifyRule{Key: k, Item: v})
		}
	}
	downgradeRules := make([]ClassifyRule, 0, len(downgradeMap))
	for k, v := range downgradeMap {
		downgradeRules = append(downgradeRules, ClassifyRule{Key: k, Item: v})
	}
	return upgradeRules, downgradeRules
}
