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
func (l *logic) SumDepositRangeActivity(ctx context.Context, userIds []int64, baseCurrency string, start, end int64) (map[int64]decimal.Decimal, error) {
	req := &cashFlow.SumAmountForUserDepositListRequest{UserDepositList: make([]*cashFlow.UserDepositListRequest, 0, len(userIds))}
	for _, uid := range userIds {
		req.UserDepositList = append(req.UserDepositList, &cashFlow.UserDepositListRequest{UserId: uid, Currency: []string{baseCurrency}, CreateTimeStart: start, CreateTimeEnd: end})
	}
	resp, err := l.svcCtx.RpcCli.CashFlowRpcClient().SumAmountForUserDepositList(l.ctx, req)
	if err != nil {
		return nil, err
	}
	if resp.BaseResp.Code != svcErr.Success {
		return nil, errors.New(resp.BaseResp.Message)
	}
	res := make(map[int64]decimal.Decimal)
	for uid, info := range resp.Sum {
		if info == nil {
			continue
		}
		if amt, ok := info.Amount[baseCurrency]; ok {
			res[uid] = decimal.RequireFromString(amt)
		}
	}
	return res, nil
}

// BatchSumDepositDeltaActivity 批量计算用户在昨日与D-181的存款差
func (l *logic) BatchSumDepositDeltaActivity(ctx context.Context, companyId int64, userIds []int64, baseCurrency string, dayStart, day181Start int64) (map[int64]decimal.Decimal, error) {
	// 昨日
	yReq := &cashFlow.SumAmountForUserDepositListRequest{UserDepositList: make([]*cashFlow.UserDepositListRequest, 0, len(userIds))}
	for _, uid := range userIds {
		yReq.UserDepositList = append(yReq.UserDepositList, &cashFlow.UserDepositListRequest{UserId: uid, Currency: []string{baseCurrency}, CreateTimeStart: dayStart, CreateTimeEnd: l.now})
	}
	yResp, err := l.svcCtx.RpcCli.CashFlowRpcClient().SumAmountForUserDepositList(l.ctx, yReq)
	if err != nil {
		return nil, err
	}
	if yResp.BaseResp.Code != svcErr.Success {
		return nil, errors.New(yResp.BaseResp.Message)
	}
	// D-181 到 D-180 的窗口移除
	oReq := &cashFlow.SumAmountForUserDepositListRequest{UserDepositList: make([]*cashFlow.UserDepositListRequest, 0, len(userIds))}
	for _, uid := range userIds {
		oReq.UserDepositList = append(oReq.UserDepositList, &cashFlow.UserDepositListRequest{UserId: uid, Currency: []string{baseCurrency}, CreateTimeStart: day181Start, CreateTimeEnd: dayStart})
	}
	oResp, err := l.svcCtx.RpcCli.CashFlowRpcClient().SumAmountForUserDepositList(l.ctx, oReq)
	if err != nil {
		return nil, err
	}
	if oResp.BaseResp.Code != svcErr.Success {
		return nil, errors.New(oResp.BaseResp.Message)
	}
	res := make(map[int64]decimal.Decimal)
	for uid, info := range yResp.Sum {
		if info != nil {
			res[uid] = decimal.RequireFromString(info.Amount[baseCurrency])
		}
	}
	for uid, info := range oResp.Sum {
		remove := decimal.Zero
		if info != nil {
			remove = decimal.RequireFromString(info.Amount[baseCurrency])
		}
		if v, ok := res[uid]; ok {
			res[uid] = v.Sub(remove)
		} else {
			res[uid] = remove.Neg()
		}
	}
	return res, nil
}

// PersistRollingActivity 统一持久化滚动窗口（首日/每日皆用）
func (l *logic) PersistRollingActivity(ctx context.Context, req *userGroup.PublishBankTypeClassifyRequest) error {
	logx.WithContext(l.ctx).Infof("PersistRollingActivity req(%+v)", req)
	resp, err := l.svcCtx.RpcCli.BankTypeRpcClient().PublishBankTypeClassify(l.ctx, req)
	if err != nil {
		return err
	}
	if resp.BaseResp.Code != svcErr.Success {
		return errors.New(resp.BaseResp.Message)
	}
	return nil
}

// ClassifyUsersActivity 对一批用户做升级/降级判定与落地（升级优先；无命中保持不变）
func (l *logic) ClassifyUsersActivity(ctx context.Context, userType int32, companyId int64, userIds []int64) error {
	if len(userIds) == 0 {
		return nil
	}
	// 拉策略
	var (
		memberStrats []*userGroup.MemberBankTypeAutoStrategy
		agentStrats  []*userGroup.AgentBankTypeAutoStrategy
		err          error
	)
	if userType == int32(users.UserType_UserTypeMember) {
		memberStrats, err = l.ListMemberAutoStrategiesActivity(ctx, companyId)
	} else {
		agentStrats, err = l.ListAgentAutoStrategiesActivity(ctx, companyId)
	}
	if err != nil {
		return err
	}
	// 拉当前银行类型（含config与滚动金额）
	if userType == int32(users.UserType_UserTypeMember) {
		req := &userGroup.ListMemberBankTypeRequest{CompanyId: companyId, WithConfig: true, UserIds: userIds}
		resp, e := l.svcCtx.RpcCli.BankTypeRpcClient().ListMemberBankType(l.ctx, req)
		if e != nil || resp.BaseResp.Code != svcErr.Success {
			if e != nil {
				return e
			}
			return errors.New(resp.BaseResp.Message)
		}
		for _, item := range resp.MemberBankTypes {
			mb := item.MemberBankType
			if mb == nil || mb.AssignSource == userGroup.BankTypeAssignSource_BankTypeAssignSourceManual {
				continue
			}
			currId := mb.CurrentConfigId
			currType := item.CurrentConfig.GetType()
			rolling := decimal.RequireFromString(mb.RollingDepositAmount)
			// 升级判定
			targetId := int64(0)
			minOrder := int32(1 << 30)
			for _, s := range memberStrats {
				if s == nil || s.Status != userGroup.BankTypeStatus_BankTypeEnabled {
					continue
				}
				include := false
				for _, sc := range s.SourceConfigs {
					if sc != nil && sc.Id == currId && sc.Type == currType {
						include = true
						break
					}
				}
				if !include {
					continue
				}
				th := decimal.RequireFromString(s.ThresholdAmount)
				if rolling.Cmp(th) >= 0 && s.StrategyOrder < minOrder {
					minOrder = s.StrategyOrder
					targetId = s.TargetConfigId
				}
			}
			if targetId > 0 && targetId != currId {
				pub := &userGroup.PublishBankTypeClassifyRequest{
					UserType:             userType,
					UserId:               mb.UserId,
					CurrentConfigId:      currId,
					TargetConfigId:       targetId,
					AssignSource:         int32(userGroup.BankTypeAssignSource_BankTypeAssignSourceSystem),
					RollingDepositAmount: mb.RollingDepositAmount,
					RollingLastCalcDate:  mb.RollingLastCalcDate,
				}
				_, _ = l.svcCtx.RpcCli.BankTypeRpcClient().PublishBankTypeClassify(l.ctx, pub)
				continue
			}
			// 降级判定：若当前目标策略阈值未达标，则按阈值落位
			currStratTh := decimal.Zero
			currStratOrder := int32(1 << 30)
			for _, s := range memberStrats {
				if s.TargetConfigId == currId {
					currStratTh = decimal.RequireFromString(s.ThresholdAmount)
					if s.StrategyOrder < currStratOrder {
						currStratOrder = s.StrategyOrder
					}
				}
			}
			if currStratOrder != int32(1<<30) && rolling.Cmp(currStratTh) < 0 {
				// 找到满足阈值的最低顺序策略
				bestId := int64(0)
				bestOrder := int32(1 << 30)
				for _, s := range memberStrats {
					th := decimal.RequireFromString(s.ThresholdAmount)
					if s.Status == userGroup.BankTypeStatus_BankTypeEnabled && rolling.Cmp(th) >= 0 && s.StrategyOrder < bestOrder {
						bestOrder = s.StrategyOrder
						bestId = s.TargetConfigId
					}
				}
				if bestId > 0 && bestId != currId {
					pub := &userGroup.PublishBankTypeClassifyRequest{
						UserType:             userType,
						UserId:               mb.UserId,
						CurrentConfigId:      currId,
						TargetConfigId:       bestId,
						AssignSource:         int32(userGroup.BankTypeAssignSource_BankTypeAssignSourceSystem),
						RollingDepositAmount: mb.RollingDepositAmount,
						RollingLastCalcDate:  mb.RollingLastCalcDate,
					}
					_, _ = l.svcCtx.RpcCli.BankTypeRpcClient().PublishBankTypeClassify(l.ctx, pub)
				}
			}
		}
		return nil
	}
	// 代理
	req := &userGroup.ListAgentBankTypeRequest{CompanyId: companyId, WithConfig: true, UserIds: userIds}
	resp, e := l.svcCtx.RpcCli.BankTypeRpcClient().ListAgentBankType(l.ctx, req)
	if e != nil || resp.BaseResp.Code != svcErr.Success {
		if e != nil {
			return e
		}
		return errors.New(resp.BaseResp.Message)
	}
	for _, item := range resp.AgentBankTypes {
		ag := item.AgentBankType
		if ag == nil || ag.AssignSource == userGroup.BankTypeAssignSource_BankTypeAssignSourceManual {
			continue
		}
		currId := ag.CurrentConfigId
		currType := item.CurrentConfig.GetType()
		rolling := decimal.RequireFromString(ag.RollingDepositAmount)
		// 升级判定
		targetId := int64(0)
		minOrder := int32(1 << 30)
		for _, s := range agentStrats {
			if s == nil || s.Status != userGroup.BankTypeStatus_BankTypeEnabled {
				continue
			}
			include := false
			for _, sc := range s.SourceConfigs {
				if sc != nil && sc.Id == currId && sc.Type == currType {
					include = true
					break
				}
			}
			if !include {
				continue
			}
			th := decimal.RequireFromString(s.ThresholdAmount)
			if rolling.Cmp(th) >= 0 && s.StrategyOrder < minOrder {
				minOrder = s.StrategyOrder
				targetId = s.TargetConfigId
			}
		}
		if targetId > 0 && targetId != currId {
			pub := &userGroup.PublishBankTypeClassifyRequest{
				UserType:             userType,
				UserId:               ag.UserId,
				CurrentConfigId:      currId,
				TargetConfigId:       targetId,
				AssignSource:         int32(userGroup.BankTypeAssignSource_BankTypeAssignSourceSystem),
				RollingDepositAmount: ag.RollingDepositAmount,
				RollingLastCalcDate:  ag.RollingLastCalcDate,
			}
			_, _ = l.svcCtx.RpcCli.BankTypeRpcClient().PublishBankTypeClassify(l.ctx, pub)
			continue
		}
		// 降级判定
		currStratTh := decimal.Zero
		currStratOrder := int32(1 << 30)
		for _, s := range agentStrats {
			if s.TargetConfigId == currId {
				currStratTh = decimal.RequireFromString(s.ThresholdAmount)
				if s.StrategyOrder < currStratOrder {
					currStratOrder = s.StrategyOrder
				}
			}
		}
		if currStratOrder != int32(1<<30) && rolling.Cmp(currStratTh) < 0 {
			bestId := int64(0)
			bestOrder := int32(1 << 30)
			for _, s := range agentStrats {
				th := decimal.RequireFromString(s.ThresholdAmount)
				if s.Status == userGroup.BankTypeStatus_BankTypeEnabled && rolling.Cmp(th) >= 0 && s.StrategyOrder < bestOrder {
					bestOrder = s.StrategyOrder
					bestId = s.TargetConfigId
				}
			}
			if bestId > 0 && bestId != currId {
				pub := &userGroup.PublishBankTypeClassifyRequest{
					UserType:             userType,
					UserId:               ag.UserId,
					CurrentConfigId:      currId,
					TargetConfigId:       bestId,
					AssignSource:         int32(userGroup.BankTypeAssignSource_BankTypeAssignSourceSystem),
					RollingDepositAmount: ag.RollingDepositAmount,
					RollingLastCalcDate:  ag.RollingLastCalcDate,
				}
				_, _ = l.svcCtx.RpcCli.BankTypeRpcClient().PublishBankTypeClassify(l.ctx, pub)
			}
		}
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
	ThresholdAmount string
	StrategyOrder   int32
}

type DowngradeMapKey struct {
	SourceConfigId int64
	SourceType     string
}

type DowngradeMapItem struct {
	TargetConfigId  int64
	TargetType      string
	ThresholdAmount string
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
				ThresholdAmount: it.ThresholdAmount,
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
				ThresholdAmount: it.ThresholdAmount,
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
				ThresholdAmount: s.ThresholdAmount,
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
				ThresholdAmount: s.ThresholdAmount,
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
