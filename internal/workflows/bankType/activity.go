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
	"github.com/zeromicro/go-zero/core/service"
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
	req := &userGroup.ListMemberBankTypeRequest{CompanyId: companyId, Pagination: &userGroup.Pagination{Page: int64(page), PageSize: int64(pageSize)}}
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
	req := &userGroup.ListAgentBankTypeRequest{CompanyId: companyId, Pagination: &userGroup.Pagination{Page: int64(page), PageSize: int64(pageSize)}}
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

// 常量定义
var (
	period       = int64(180 * 24 * 60 * 60 * 1000) // 180天的毫秒数
	skipInterval = int64(24 * 60 * 60 * 1000)       // 24小时毫秒数

	testPeriod       = int64(20 * 60 * 1000) // 测试期间，20分钟毫秒数
	testSkipInterval = int64(20 * 60 * 1000) // 测试期间，20分钟毫秒数
)

// 代码使用变量
var (
	per    int64 // 代码使用变量
	skiInt int64 // 代码使用变量
)

func setPeriodAndSkipInterval(mode string) {
	if mode == service.DevMode || mode == service.TestMode {
		per = testPeriod
		skiInt = testSkipInterval
	} else {
		per = period
		skiInt = skipInterval
	}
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
	isSkipClassification bool
}

type ClassifyAndPersistAgentParams struct {
	UpgradeRules   []ClassifyRule
	DowngradeRules []ClassifyRule
	Items          []*userGroup.AgentBankTypeWithConfig
	Currency       string
}

// ClassifyAndPersistAgentActivity 代理银行类型分类并发布（使用可 JSON 序列化的活动入参）
func (l *logic) ClassifyAndPersistAgentActivity(ctx context.Context, params ClassifyAndPersistAgentParams) error {
	setPeriodAndSkipInterval(l.svcCtx.Config.Mode)
	userInfoMap, amountAddMap, amountSubMap := l.buildUserInfoAgent(params.Items, l.dayStart)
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
	setPeriodAndSkipInterval(l.svcCtx.Config.Mode)
	userInfoMap, amountAddMap, amountSubMap := l.buildUserInfoMember(params.Items, l.dayStart)
	if err := l.accumulateAmountsWithHeartbeat(ctx, params.Currency, amountAddMap, amountSubMap, userInfoMap); err != nil {
		return err
	}
	upgradeMap := make(map[ClassifyMapKey]ClassifyMapItem, len(params.UpgradeRules))
	for _, r := range params.UpgradeRules {
		upgradeMap[r.Key] = r.Item
	}
	downgradeMap := make(map[ClassifyMapKey]ClassifyMapItem, len(params.DowngradeRules))
	for _, r := range params.DowngradeRules {
		downgradeMap[r.Key] = r.Item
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

// buildUserInfoAgent 构造用户基线与滑动窗口
func (l *logic) buildUserInfoAgent(items []*userGroup.AgentBankTypeWithConfig, dayStart int64) (map[int64]userInfo, map[timeRange][]int64, map[timeRange][]int64) {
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
			isSkipClassification: l.isSkipClassification(it.AgentBankType.AssignSource, it.AgentBankType.ConfigUpdatedAt),
		}
		if it.AgentBankType.RollingLastCalcDate == 0 { // 初始化
			key := timeRange{dayStart - per, dayStart}
			amountAddMap[key] = append(amountAddMap[key], it.AgentBankType.UserId)
		} else { // 增量
			key := timeRange{it.AgentBankType.RollingLastCalcDate, dayStart}
			amountAddMap[key] = append(amountAddMap[key], it.AgentBankType.UserId)
			diff := dayStart - it.AgentBankType.RollingLastCalcDate
			start := it.AgentBankType.RollingLastCalcDate - per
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
func (l *logic) buildUserInfoMember(items []*userGroup.MemberBankTypeWithConfig, dayStart int64) (map[int64]userInfo, map[timeRange][]int64, map[timeRange][]int64) {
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
			isSkipClassification: l.isSkipClassification(it.MemberBankType.AssignSource, it.MemberBankType.ConfigUpdatedAt),
		}
		if it.MemberBankType.RollingLastCalcDate == 0 { // 初始化
			key := timeRange{dayStart - per, dayStart}
			amountAddMap[key] = append(amountAddMap[key], it.MemberBankType.UserId)
		} else { // 增量
			key := timeRange{it.MemberBankType.RollingLastCalcDate, dayStart}
			amountAddMap[key] = append(amountAddMap[key], it.MemberBankType.UserId)
			diff := dayStart - it.MemberBankType.RollingLastCalcDate
			start := it.MemberBankType.RollingLastCalcDate - per
			end := start + diff
			if end > it.MemberBankType.CreateTime { // 减量
				subKey := timeRange{start, end}
				amountSubMap[subKey] = append(amountSubMap[subKey], it.MemberBankType.UserId)
			}
		}
	}
	return userInfoMap, amountAddMap, amountSubMap
}

func (l *logic) isSkipClassification(source userGroup.BankTypeAssignSource, updateTime int64) bool {
	if source != userGroup.BankTypeAssignSource_BankTypeAssignSourceManual {
		return false
	}
	return updateTime >= l.now-skiInt && updateTime < l.now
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

// 执行会员银行类型调动
func (l *logic) ExecuteBankTypeTransferActivity(ctx context.Context, req *userGroup.ExecuteTransferJobRequest) error {
	resp, err := l.svcCtx.RpcCli.BankTypeRpcClient().ExecuteTransferJob(l.ctx, req)
	if err != nil {
		return err
	}
	if resp.BaseResp.Code != svcErr.Success {
		return errors.New(resp.BaseResp.Message)
	}
	return nil
}

// 保存会员银行类型调动
func (l *logic) SaveMemberBankTypeTransferActivity(ctx context.Context, req *userGroup.SaveMemberBankTypeRequest) error {
	resp, err := l.svcCtx.RpcCli.BankTypeRpcClient().SaveMemberBankType(l.ctx, req)
	if err != nil {
		return err
	}
	if resp.BaseResp.Code != svcErr.Success {
		return errors.New(resp.BaseResp.Message)
	}
	return nil
}

// 保存代理银行类型调动
func (l *logic) SaveAgentBankTypeTransferActivity(ctx context.Context, req *userGroup.SaveAgentBankTypeRequest) error {
	resp, err := l.svcCtx.RpcCli.BankTypeRpcClient().SaveAgentBankType(l.ctx, req)
	if err != nil {
		return err
	}
	if resp.BaseResp.Code != svcErr.Success {
		return errors.New(resp.BaseResp.Message)
	}
	return nil
}

// 根据jobid获取job详情
func (l *logic) GetTransferJobActivity(ctx context.Context, jobId int64) (*userGroup.TransferJob, error) {
	resp, err := l.svcCtx.RpcCli.BankTypeRpcClient().GetTransferJobDetail(l.ctx, &userGroup.GetTransferJobDetailRequest{JobId: jobId})
	if err != nil {
		return nil, err
	}
	if resp.BaseResp.Code != svcErr.Success {
		return nil, errors.New(resp.BaseResp.Message)
	}
	return resp.Job, nil
}

// tryUpgrade 升级判断：达标则写入目标并返回true
func tryUpgrade(info *userInfo, upgrade map[ClassifyMapKey]ClassifyMapItem) bool {
	if info.isSkipClassification {
		return false
	}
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
	if info.isSkipClassification {
		return false
	}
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
