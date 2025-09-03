package bankType

import (
	"context"
	"errors"

	"git.168tzi.com/cash/common/protocol/cashFlow"
	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"github.com/shopspring/decimal"
	"github.com/zeromicro/go-zero/core/logx"
	"go.temporal.io/sdk/activity"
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

// ---------- 升级/降级映射构造 ----------

type ClassifyMapKey struct {
	SourceConfigId int64
	SourceType     string
}

type ClassifyMapItem struct {
	TargetConfigId  int64
	TargetType      string
	ThresholdAmount decimal.Decimal
	StrategyOrder   int32
}

// 用于跨 Temporal 边界传输的可 JSON 序列化结构(map转成slice)
type ClassifyRule struct {
	Key  ClassifyMapKey
	Item ClassifyMapItem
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

type ClassifyAndPersistAgentParams struct {
	UpgradeRules   []ClassifyRule
	DowngradeRules []ClassifyRule
	Items          []*userGroup.AgentBankTypeWithConfig
	Currency       string
}

// ClassifyAndPersistAgentActivity 代理银行类型分类并发布（使用可 JSON 序列化的活动入参）
func (l *logic) ClassifyAndPersistAgentActivity(ctx context.Context, params ClassifyAndPersistAgentParams) error {
	userInfoMap, amountAddMap, amountSubMap := buildUserInfoAgent(params.Items, l.dayStart)
	if err := l.accumulateAmountsWithHeartbeat(ctx, params.Currency, amountAddMap, amountSubMap, userInfoMap); err != nil {
		return err
	}
	// 在 Activity 内部重建查找用的 map，避免在参数中使用不可编码的 map key
	upgradeMap := make(map[ClassifyMapKey]ClassifyMapItem, len(params.UpgradeRules))
	for _, r := range params.UpgradeRules {
		key := ClassifyMapKey{SourceConfigId: r.Key.SourceConfigId, SourceType: r.Key.SourceType}
		upgradeMap[key] = r.Item
	}
	downgradeMap := make(map[ClassifyMapKey]ClassifyMapItem, len(params.DowngradeRules))
	for _, r := range params.DowngradeRules {
		key := ClassifyMapKey{SourceConfigId: r.Key.SourceConfigId, SourceType: r.Key.SourceType}
		downgradeMap[key] = r.Item
	}

	// 执行分类并持久化
	for _, info := range userInfoMap {
		if !tryUpgrade(&info, upgradeMap) {
			_ = tryDowngrade(&info, downgradeMap)
		}
		if err := persistRolling(context.TODO(), &l.svcCtx.RpcCli, &info); err != nil {
			return err
		}
	}
	return nil
}

type ClassifyAndPersistMemberParams struct {
	UpgradeRules   []ClassifyRule
	DowngradeRules []ClassifyRule
	Items          []*userGroup.MemberBankTypeWithConfig
	Currency       string
}

// ClassifyAndPersistMemberActivity 会员银行类型分类并发布（使用可 JSON 序列化的活动入参）
func (l *logic) ClassifyAndPersistMemberActivity(ctx context.Context, params ClassifyAndPersistMemberParams) error {
	userInfoMap, amountAddMap, amountSubMap := buildUserInfoMember(params.Items, l.dayStart)
	if err := l.accumulateAmountsWithHeartbeat(ctx, params.Currency, amountAddMap, amountSubMap, userInfoMap); err != nil {
		return err
	}
	upgradeMap := make(map[ClassifyMapKey]ClassifyMapItem, len(params.UpgradeRules))
	for _, r := range params.UpgradeRules {
		key := ClassifyMapKey{SourceConfigId: r.Key.SourceConfigId, SourceType: r.Key.SourceType}
		upgradeMap[key] = r.Item
	}
	downgradeMap := make(map[ClassifyMapKey]ClassifyMapItem, len(params.DowngradeRules))
	for _, r := range params.DowngradeRules {
		key := ClassifyMapKey{SourceConfigId: r.Key.SourceConfigId, SourceType: r.Key.SourceType}
		downgradeMap[key] = r.Item
	}
	for _, info := range userInfoMap {
		if !tryUpgrade(&info, upgradeMap) {
			_ = tryDowngrade(&info, downgradeMap)
		}
		if err := persistRolling(context.TODO(), &l.svcCtx.RpcCli, &info); err != nil {
			return err
		}
	}
	return nil
}

// accumulateAmounts 汇总增量/减量到用户基线
func (l *logic) accumulateAmountsWithHeartbeat(ctx context.Context, currency string, amountAddMap map[timeRange][]int64, amountSubMap map[timeRange][]int64, userInfoMap map[int64]userInfo) error {
	processed := 0
	for key, ids := range amountAddMap {
		amt, err := l.sumDepositRange(ids, currency, key[0], key[1])
		if err != nil {
			return err
		}
		for uid, v := range amt {
			info := userInfoMap[uid]
			info.RollingDepositAmount = info.RollingDepositAmount.Add(v)
			userInfoMap[uid] = info
		}
		processed++
		if processed%10 == 0 {
			activity.RecordHeartbeat(ctx, processed)
		}
	}
	for key, ids := range amountSubMap {
		amt, err := l.sumDepositRange(ids, currency, key[0], key[1])
		if err != nil {
			return err
		}
		for uid, v := range amt {
			info := userInfoMap[uid]
			info.RollingDepositAmount = info.RollingDepositAmount.Sub(v)
			userInfoMap[uid] = info
		}
		processed++
		if processed%10 == 0 {
			activity.RecordHeartbeat(ctx, processed)
		}
	}
	return nil
}

// sumDepositRange 批量汇总充值（指定时间范围）
func (l *logic) sumDepositRange(userIds []int64, currency string, start, end int64) (map[int64]decimal.Decimal, error) {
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

// tryUpgrade 升级判断：达标则写入目标并返回true
func tryUpgrade(info *userInfo, upgrade map[ClassifyMapKey]ClassifyMapItem) bool {
	key := ClassifyMapKey{SourceConfigId: info.currentConfigId, SourceType: info.currentConfigType}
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
func tryDowngrade(info *userInfo, downgrade map[ClassifyMapKey]ClassifyMapItem) bool {
	key := ClassifyMapKey{SourceConfigId: info.currentConfigId, SourceType: info.currentConfigType}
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

// persistRolling 统一持久化滚动窗口（首日/每日皆用）
func persistRolling(ctx context.Context, rpcCli *svc.RpcClient, info *userInfo) error {
	logx.WithContext(ctx).Infof("persistRolling req(%+v)", info)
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
	resp, err := rpcCli.BankTypeRpcClient().PublishBankTypeClassify(ctx, req)
	if err != nil {
		return err
	}
	if resp.BaseResp.Code != svcErr.Success {
		return errors.New(resp.BaseResp.Message)
	}
	return nil
}
