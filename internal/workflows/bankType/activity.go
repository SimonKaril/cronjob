package bankType

import (
	"context"
	"errors"

	"git.168tzi.com/cash/common/protocol/cashFlow"
	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"github.com/shopspring/decimal"
	"github.com/zeromicro/go-zero/core/logx"
)

// ListCompaniesActivity 按时区过滤公司列表
func (l *logic) ListCompaniesActivity(ctx context.Context, timezone string) ([]*users.CompanyElementInfo, error) {
	logx.WithContext(l.ctx).Infof("ListCompaniesActivity start tz(%s)", timezone)
	defer logx.WithContext(l.ctx).Infof("ListCompaniesActivity end tz(%s)", timezone)
	resp, err := l.svcCtx.RpcCli.UserRpcClient().GetCompanyList(l.ctx, &users.GetCompanyListRequest{})
	if err != nil {
		return nil, err
	}
	if resp.BaseResp.Code != svcErr.Success {
		return nil, errors.New(resp.BaseResp.Message)
	}
	list := make([]*users.CompanyElementInfo, 0, len(resp.ElementList))
	for _, c := range resp.ElementList {
		if c.Company.CompanyExtra.Timezone == timezone {
			list = append(list, c)
		}
	}
	return list, nil
}

// ListMemberBankTypePageActivity 分页列出会员银行类型
func (l *logic) ListMemberBankTypePageActivity(ctx context.Context, companyId int64, page, pageSize int32) ([]*userGroup.MemberBankTypeWithConfig, error) {
	req := &userGroup.ListMemberBankTypeRequest{CompanyId: companyId, WithConfig: true, Pagination: &userGroup.Pagination{Page: int64(page), PageSize: int64(pageSize)}}
	resp, err := l.svcCtx.RpcCli.BankTypeRpcClient().ListMemberBankType(l.ctx, req)
	if err != nil {
		return nil, err
	}
	if resp.BaseResp.Code != svcErr.Success {
		return nil, errors.New(resp.BaseResp.Message)
	}
	return resp.MemberBankTypes, nil
}

// ListAgentBankTypePageActivity 分页列出代理银行类型
func (l *logic) ListAgentBankTypePageActivity(ctx context.Context, companyId int64, page, pageSize int32) ([]*userGroup.AgentBankTypeWithConfig, error) {
	req := &userGroup.ListAgentBankTypeRequest{CompanyId: companyId, WithConfig: true, Pagination: &userGroup.Pagination{Page: int64(page), PageSize: int64(pageSize)}}
	resp, err := l.svcCtx.RpcCli.BankTypeRpcClient().ListAgentBankType(l.ctx, req)
	if err != nil {
		return nil, err
	}
	if resp.BaseResp.Code != svcErr.Success {
		return nil, errors.New(resp.BaseResp.Message)
	}
	return resp.AgentBankTypes, nil
}

// ListMemberAutoMapsActivity 拉取会员自动映射（全量）
func (l *logic) ListMemberAutoMapsActivity(ctx context.Context, companyId int64) ([]*userGroup.MemberBankTypeAutoMap, error) {
	req := &userGroup.ListMemberBankTypeAutoMapsRequest{CompanyId: companyId}
	resp, err := l.svcCtx.RpcCli.BankTypeRpcClient().ListMemberBankTypeAutoMaps(l.ctx, req)
	if err != nil {
		return nil, err
	}
	if resp.BaseResp.Code != svcErr.Success {
		return nil, errors.New(resp.BaseResp.Message)
	}
	return resp.Items, nil
}

// ListAgentAutoMapsActivity 拉取代理自动映射（全量）
func (l *logic) ListAgentAutoMapsActivity(ctx context.Context, companyId int64) ([]*userGroup.AgentBankTypeAutoMap, error) {
	req := &userGroup.ListAgentBankTypeAutoMapsRequest{CompanyId: companyId}
	resp, err := l.svcCtx.RpcCli.BankTypeRpcClient().ListAgentBankTypeAutoMaps(l.ctx, req)
	if err != nil {
		return nil, err
	}
	if resp.BaseResp.Code != svcErr.Success {
		return nil, errors.New(resp.BaseResp.Message)
	}
	return resp.Items, nil
}

// ListMemberAutoStrategiesActivity 拉取会员自动策略（全量）
func (l *logic) ListMemberAutoStrategiesActivity(ctx context.Context, companyId int64) ([]*userGroup.MemberBankTypeAutoStrategy, error) {
	req := &userGroup.ListMemberBankTypeAutoStrategiesRequest{CompanyId: companyId}
	resp, err := l.svcCtx.RpcCli.BankTypeRpcClient().ListMemberBankTypeAutoStrategies(l.ctx, req)
	if err != nil {
		return nil, err
	}
	if resp.BaseResp.Code != svcErr.Success {
		return nil, errors.New(resp.BaseResp.Message)
	}
	return resp.Items, nil
}

// ListAgentAutoStrategiesActivity 拉取代理自动策略（全量）
func (l *logic) ListAgentAutoStrategiesActivity(ctx context.Context, companyId int64) ([]*userGroup.AgentBankTypeAutoStrategy, error) {
	req := &userGroup.ListAgentBankTypeAutoStrategiesRequest{CompanyId: companyId}
	resp, err := l.svcCtx.RpcCli.BankTypeRpcClient().ListAgentBankTypeAutoStrategies(l.ctx, req)
	if err != nil {
		return nil, err
	}
	if resp.BaseResp.Code != svcErr.Success {
		return nil, errors.New(resp.BaseResp.Message)
	}
	return resp.Items, nil
}

// SumDepositRangeActivity 批量汇总充值（指定时间范围）
func (l *logic) SumDepositRangeActivity(ctx context.Context, userIds []int64, currency string, start, end int64) (map[int64]decimal.Decimal, error) {
	req := &cashFlow.GetUsersDepositAmountRequest{Ids: userIds, StartTime: start, EndTime: end}
	resp, err := l.svcCtx.RpcCli.CashFlowRpcClient().GetUsersDepositAmount(l.ctx, req)
	if err != nil {
		return nil, err
	}
	if resp.BaseResp.Code != svcErr.Success {
		return nil, errors.New(resp.BaseResp.Message)
	}
	res := make(map[int64]decimal.Decimal)
	for uid, info := range resp.Data {
		if info == nil {
			continue
		}
		if amt, ok := info.Amount[currency]; ok {
			res[uid] = decimal.RequireFromString(amt)
		}
	}
	return res, nil
}

type userInfo struct {
	userType             int32
	userId               int64
	currentConfigId      int64
	currentConfigType    string
	targetConfigId       int64
	targetConfigType     string
	assignSource         int32
	RollingDepositAmount decimal.Decimal
	lastCalcDate         int64
}

type classifyParams struct {
	upgradeMap   map[UpgradeMapKey]UpgradeMapItem
	downgradeMap map[DowngradeMapKey]DowngradeMapItem
	userInfoMap  map[int64]userInfo
}

// tryUpgrade 升级判断：达标则写入目标并返回true
func (l *logic) tryUpgrade(info *userInfo, upgrade map[UpgradeMapKey]UpgradeMapItem) bool {
	key := UpgradeMapKey{SourceConfigId: info.currentConfigId, SourceType: info.currentConfigType}
	item, ok := upgrade[key]
	if !ok {
		return false
	}
	if info.RollingDepositAmount.GreaterThanOrEqual(item.ThresholdAmount) {
		info.targetConfigId = item.TargetConfigId
		info.targetConfigType = item.TargetType
		return true
	}
	return false
}

// tryDowngrade 降级判断：未达标则写入目标并返回true
func (l *logic) tryDowngrade(info *userInfo, downgrade map[DowngradeMapKey]DowngradeMapItem) bool {
	key := DowngradeMapKey{SourceConfigId: info.currentConfigId, SourceType: info.currentConfigType}
	item, ok := downgrade[key]
	if !ok {
		return false
	}
	if info.RollingDepositAmount.LessThan(item.ThresholdAmount) {
		info.targetConfigId = item.TargetConfigId
		info.targetConfigType = item.TargetType
		return true
	}
	return false
}

// ClassifyAndPersistActivity 分类并发布
func (l *logic) ClassifyAndPersistActivity(ctx context.Context, upgradeMap map[UpgradeMapKey]UpgradeMapItem, downgradeMap map[DowngradeMapKey]DowngradeMapItem, userInfoMap map[int64]userInfo) error {
	params := &classifyParams{userInfoMap: userInfoMap, upgradeMap: upgradeMap, downgradeMap: downgradeMap}
	classified := l.classifyUsers(params)
	for _, info := range classified {
		if err := l.persistRolling(context.TODO(), &info); err != nil {
			return err
		}
	}
	return nil
}

// classifyUsers 对一批用户做升级/降级判定与落地（升级优先；无命中保持不变）
func (l *logic) classifyUsers(params *classifyParams) map[int64]userInfo {
	upgradeMap, downgradeMap := params.upgradeMap, params.downgradeMap
	userInfoMap := params.userInfoMap
	for userId, v := range userInfoMap {
		info := v
		if l.tryUpgrade(&info, upgradeMap) {
			userInfoMap[userId] = info
			continue
		}
		_ = l.tryDowngrade(&info, downgradeMap)
		userInfoMap[userId] = info
	}
	return userInfoMap
}

// persistRolling 统一持久化滚动窗口（首日/每日皆用）
func (l *logic) persistRolling(ctx context.Context, info *userInfo) error {
	logx.WithContext(l.ctx).Infof("persistRolling req(%+v)", info)
	if info.currentConfigId == info.targetConfigId {
		return nil
	}
	req := &userGroup.PublishBankTypeClassifyRequest{
		UserType:             info.userType,
		UserId:               info.userId,
		CurrentConfigId:      info.currentConfigId,
		CurrentConfigType:    info.currentConfigType,
		TargetConfigId:       info.targetConfigId,
		TargetConfigType:     info.targetConfigType,
		AssignSource:         info.assignSource,
		RollingDepositAmount: info.RollingDepositAmount.String(),
		RollingLastCalcDate:  info.lastCalcDate,
	}
	resp, err := l.svcCtx.RpcCli.BankTypeRpcClient().PublishBankTypeClassify(ctx, req)
	if err != nil {
		return err
	}
	if resp.BaseResp.Code != svcErr.Success {
		return errors.New(resp.BaseResp.Message)
	}
	return nil
}

// ---------- 升级/降级映射构造 ----------

type UpgradeMapKey struct {
	SourceConfigId int64
	SourceType     string
}

type UpgradeMapItem struct {
	TargetConfigId  int64
	TargetType      string
	ThresholdAmount decimal.Decimal
	StrategyOrder   int32
}

type DowngradeMapKey struct {
	SourceConfigId int64
	SourceType     string
}

type DowngradeMapItem struct {
	TargetConfigId  int64
	TargetType      string
	ThresholdAmount decimal.Decimal
	StrategyId      int64
	StrategyOrder   int32
}

// BuildMemberUpgradeMapActivity 基于 AutoMap 构造：source(key)->候选目标(取strategy_order最小者)
func (l *logic) BuildMemberUpgradeMapActivity(items []*userGroup.MemberBankTypeAutoMap) map[UpgradeMapKey]UpgradeMapItem {
	m := make(map[UpgradeMapKey]UpgradeMapItem)
	for _, it := range items {
		key := UpgradeMapKey{SourceConfigId: it.SourceConfigId, SourceType: it.SourceType}
		if old, ok := m[key]; !ok || it.StrategyOrder < old.StrategyOrder {
			newItem := UpgradeMapItem{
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

// BuildAgentUpgradeMapActivity 基于 AutoMap 构造：source(key)->候选目标(取strategy_order最小者)
func (l *logic) BuildAgentUpgradeMapActivity(items []*userGroup.AgentBankTypeAutoMap) map[UpgradeMapKey]UpgradeMapItem {
	m := make(map[UpgradeMapKey]UpgradeMapItem)
	for _, it := range items {
		key := UpgradeMapKey{SourceConfigId: it.SourceConfigId, SourceType: it.SourceType}
		if old, ok := m[key]; !ok || it.StrategyOrder < old.StrategyOrder {
			newItem := UpgradeMapItem{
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

// BuildMemberDowngradeMapActivity 基于策略构造：source(key)->候选目标(取strategy_order最小者)
// 需要采用双循环
func (l *logic) BuildMemberDowngradeMapActivity(strats []*userGroup.MemberBankTypeAutoStrategy) map[DowngradeMapKey]DowngradeMapItem {
	m := make(map[DowngradeMapKey]DowngradeMapItem)
	// 先构造基础索引
	for _, s := range strats {
		if s == nil {
			continue
		}
		key := DowngradeMapKey{SourceConfigId: s.TargetConfigId, SourceType: s.TargetType}
		if _, ok := m[key]; !ok || s.StrategyOrder < m[key].StrategyOrder {
			m[key] = DowngradeMapItem{
				TargetConfigId:  s.TargetConfigId,
				TargetType:      s.TargetType,
				ThresholdAmount: decimal.RequireFromString(s.ThresholdAmount),
				StrategyId:      s.Id,
				StrategyOrder:   s.StrategyOrder,
			}
		}
		// 找前一个策略（降级）
		for _, ts := range strats {
			if ts == nil || ts.Status != userGroup.BankTypeStatus_BankTypeEnabled || ts.TargetConfigId != s.TargetConfigId {
				continue
			}
			if ts.StrategyOrder == m[key].StrategyOrder-1 {
				item := DowngradeMapItem{
					TargetConfigId:  ts.TargetConfigId,
					TargetType:      ts.TargetType,
					ThresholdAmount: m[key].ThresholdAmount,
					StrategyId:      ts.Id,
					StrategyOrder:   ts.StrategyOrder,
				}
				m[key] = item
				break
			}
		}
	}
	return m
}

// BuildAgentDowngradeMapActivity 同上（代理）
func (l *logic) BuildAgentDowngradeMapActivity(strats []*userGroup.AgentBankTypeAutoStrategy) map[DowngradeMapKey]DowngradeMapItem {
	m := make(map[DowngradeMapKey]DowngradeMapItem)
	// 先构造基础索引
	for _, s := range strats {
		if s == nil {
			continue
		}
		key := DowngradeMapKey{SourceConfigId: s.TargetConfigId, SourceType: s.TargetType}
		if _, ok := m[key]; !ok || s.StrategyOrder < m[key].StrategyOrder {
			m[key] = DowngradeMapItem{
				TargetConfigId:  s.TargetConfigId,
				TargetType:      s.TargetType,
				ThresholdAmount: decimal.RequireFromString(s.ThresholdAmount),
				StrategyId:      s.Id,
				StrategyOrder:   s.StrategyOrder,
			}
		}
		// 找前一个策略（降级）
		for _, ts := range strats {
			if ts == nil || ts.Status != userGroup.BankTypeStatus_BankTypeEnabled || ts.TargetConfigId != s.TargetConfigId {
				continue
			}
			if ts.StrategyOrder == m[key].StrategyOrder-1 {
				item := DowngradeMapItem{
					TargetConfigId:  ts.TargetConfigId,
					TargetType:      ts.TargetType,
					ThresholdAmount: m[key].ThresholdAmount,
					StrategyId:      ts.Id,
					StrategyOrder:   ts.StrategyOrder,
				}
				m[key] = item
				break
			}
		}
	}
	return m
}
