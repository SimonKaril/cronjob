package bankType

import (
	"context"
	"errors"
	"slices"
	"strconv"

	"git.168tzi.com/cash/common/protocol/cashFlow"
	"git.168tzi.com/cash/common/protocol/finance"
	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/cronjob/base"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"github.com/samber/lo"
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

	testPeriod       = int64(2 * 40 * 60 * 1000) // 测试期间，80分钟毫秒数
	testSkipInterval = int64(2 * 20 * 60 * 1000) // 测试期间，40分钟毫秒数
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
	upgradeMap := make(map[ClassifyMapKey][]ClassifyMapItem, len(params.UpgradeRules))
	for _, r := range params.UpgradeRules {
		key := ClassifyMapKey{SourceConfigId: r.Key.SourceConfigId, SourceType: r.Key.SourceType}
		if _, ok := upgradeMap[key]; !ok {
			upgradeMap[key] = make([]ClassifyMapItem, 0)
		}
		upgradeMap[key] = append(upgradeMap[key], r.Item)
	}

	downgradeMap := make([]ClassifyMapItem, 0, len(params.DowngradeRules))
	for _, r := range params.DowngradeRules {
		downgradeMap = append(downgradeMap, r.Item)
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
	// 会员支持跨级升级：对应多档目标，按金额取可达最高档

	upgradeMapMulti := make(map[ClassifyMapKey][]ClassifyMapItem)
	for _, r := range params.UpgradeRules {
		upgradeMapMulti[r.Key] = append(upgradeMapMulti[r.Key], r.Item)
	}

	downgradeMapMulti := make([]ClassifyMapItem, 0)
	for _, r := range params.DowngradeRules {
		downgradeMapMulti = append(downgradeMapMulti, r.Item)
	}
	for _, info := range userInfoMap {
		if !tryUpgradeMember(&info, upgradeMapMulti) {
			_ = tryDowngradeMember(&info, downgradeMapMulti)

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

// 检查工单状态
func (l *logic) CheckTransferJobStatusActivity(ctx context.Context, jobId int64) (bool, error) {
	job, err := l.svcCtx.RpcCli.BankTypeRpcClient().GetTransferJobDetail(l.ctx, &userGroup.GetTransferJobDetailRequest{JobId: jobId})
	if err != nil {
		return true, err
	}
	if job.BaseResp.Code != svcErr.Success {
		return true, errors.New(job.BaseResp.Message)
	}
	if job.Job != nil {
		if job.Job.Status == userGroup.TransferJobStatus_TransferJobCompleted || job.Job.Status == userGroup.TransferJobStatus_TransferJobCanceled {
			logx.WithContext(l.ctx).Infof("job(%d) is completed or canceled, skip filter job", jobId)
			return true, nil
		}
	}
	return false, nil
}

// 过滤会员通过基础条件
func (l *logic) FilterMemberByBaseActivity(ctx context.Context, filter *userGroup.TransferFilter, page *users.Pagination) (struct {
	Useritems map[int64]*userGroup.TransferUserItem
	Total     int64
}, error) {
	result := struct {
		Useritems map[int64]*userGroup.TransferUserItem
		Total     int64
	}{
		Useritems: make(map[int64]*userGroup.TransferUserItem),
	}
	if filter == nil {
		return result, errors.New("filter is nil")
	}

	req := &users.ListAllMemberRequest{
		CompanyId:  []int64{filter.CompanyId},
		Status:     filter.UserStatus,
		Pagination: page,
	}
	if filter.CreateStartTime != nil {
		req.CreatedStartTime = *filter.CreateStartTime
	}
	if filter.CreateEndTime != nil {
		req.CreatedEndTime = *filter.CreateEndTime
	}
	if filter.LastLoginBeforeTime != nil {
		req.LastLoginTime = *filter.LastLoginBeforeTime
	}
	memberResp, err := l.svcCtx.RpcCli.UserRpcClient().ListAllMember(l.ctx, req)
	if err != nil {
		return result, err
	}
	if memberResp == nil || memberResp.BaseResp.Code != svcErr.Success {
		return result, errors.New(memberResp.BaseResp.Message)
	}
	if len(memberResp.Members) == 0 {
		return result, nil
	}

	for _, member := range memberResp.Members {
		if member == nil {
			continue
		}
		result.Useritems[member.User.Id] = &userGroup.TransferUserItem{
			JobId:        filter.JobId,
			UserId:       member.User.Id,
			AccountName:  member.User.Account,
			UserType:     int32(users.UserType_UserTypeMember),
			AgentId:      member.User.AgentId,
			RegisterTime: member.User.CreateTime,
			ItemStatus:   userGroup.UserItemStatus_UserItemStatusNotStarted,
			CompanyId:    filter.CompanyId,
		}
	}
	result.Total = memberResp.Pagination.Total
	return result, nil
}

// 过滤代理通过基础条件
func (l *logic) FilterAgentByBaseActivity(ctx context.Context, filter *userGroup.TransferFilter) (map[int64]*userGroup.TransferUserItem, error) {
	if filter == nil {
		logx.WithContext(l.ctx).Errorf("failed to filter agent list by base: filter is nil")
		return nil, errors.New("filter is nil")
	}
	req := &users.ListAllAgentRequest{
		CompanyId: filter.CompanyId,
		Status:    filter.UserStatus,
	}
	if filter.CreateStartTime != nil {
		req.CreatedStartTime = *filter.CreateStartTime
	}
	if filter.CreateEndTime != nil {
		req.CreatedEndTime = *filter.CreateEndTime
	}
	if filter.LastLoginBeforeTime != nil {
		req.LastLoginTime = *filter.LastLoginBeforeTime
	}
	agentResp, err := l.svcCtx.RpcCli.UserRpcClient().ListAllAgent(l.ctx, req)
	if err != nil {
		return nil, err
	}
	if agentResp == nil || agentResp.BaseResp.Code != svcErr.Success {
		return nil, errors.New(agentResp.BaseResp.Message)
	}
	if len(agentResp.Agents) == 0 {
		return nil, nil
	}

	userItemsMap := make(map[int64]*userGroup.TransferUserItem, len(agentResp.Agents))
	for _, agent := range agentResp.Agents {
		if agent == nil {
			continue
		}
		userItemsMap[agent.Id] = &userGroup.TransferUserItem{
			JobId:        filter.JobId,
			UserId:       agent.Id,
			AccountName:  agent.Account,
			UserType:     int32(users.UserType_UserTypeAgent),
			AgentId:      agent.AgentId,
			RegisterTime: agent.CreateTime,
			ItemStatus:   userGroup.UserItemStatus_UserItemStatusNotStarted,
			CompanyId:    filter.CompanyId,
		}
	}
	return userItemsMap, nil
}

// 通过风险等级过滤用户
func (l *logic) FilterMebmberByRiskLevelActivity(ctx context.Context, filter *userGroup.TransferFilter, userItemsMap *map[int64]*userGroup.TransferUserItem) (map[int64]*userGroup.TransferUserItem, error) {
	if filter == nil {
		logx.WithContext(l.ctx).Errorf("failed to filter risk level: filter is nil")
		return nil, errors.New("filter is nil")
	}
	if userItemsMap == nil || len(*userItemsMap) == 0 {
		logx.WithContext(l.ctx).Errorf("failed to filter risk level: userItemsMap is nil")
		return *userItemsMap, nil
	}
	userIdList := lo.MapToSlice((*userItemsMap), func(id int64, item *userGroup.TransferUserItem) int64 {
		return item.UserId
	})
	userExtraResp, err := l.svcCtx.RpcCli.UserRpcClient().GetExtraInfoByUserId(l.ctx, &users.GetExtraInfoByUserIsdRequest{UserType: users.UserType_UserTypeMember, UserIds: userIdList})
	if err != nil {
		return nil, err
	}
	if userExtraResp == nil || userExtraResp.BaseResp.Code != svcErr.Success {
		return *userItemsMap, errors.New(userExtraResp.BaseResp.Message)
	}

	extraMap := lo.SliceToMap(userExtraResp.ExtraInfos, func(extra *users.MemberExtra) (int64, *users.MemberExtra) {
		return extra.UserId, extra
	})
	fiskLevelNil := int32(0)
	for _, user := range *userItemsMap {

		if user == nil {
			continue
		}
		if v, ok := extraMap[user.UserId]; !ok || v == nil {
			continue
		}

		(*userItemsMap)[user.UserId].RiskLevel = extraMap[user.UserId].RiskLevel
		if len(filter.RiskLevels) == 0 {
			continue
		}

		// 无风险条件过滤
		if (*userItemsMap)[user.UserId].RiskLevel == "" && slices.Contains(filter.RiskLevels, fiskLevelNil) {
			continue
		}

		riskLevel, err := strconv.ParseInt(user.RiskLevel, 10, 32)
		if err != nil {
			delete((*userItemsMap), user.UserId)
			logx.WithContext(l.ctx).Errorf("failed to parse risk level: %v", err)
			continue
		}
		if !slices.Contains(filter.RiskLevels, int32(riskLevel)) {
			delete((*userItemsMap), user.UserId)
		}
	}
	return *userItemsMap, nil
}

// 通过风险等级过滤用户
func (l *logic) FilterAgentByRiskLevelActivity(ctx context.Context, filter *userGroup.TransferFilter, userItemsMap *map[int64]*userGroup.TransferUserItem) (map[int64]*userGroup.TransferUserItem, error) {
	if filter == nil {
		logx.WithContext(l.ctx).Errorf("failed to filter risk level: filter is nil")
		return nil, errors.New("filter is nil")
	}
	if userItemsMap == nil || len(*userItemsMap) == 0 {
		logx.WithContext(l.ctx).Errorf("failed to filter risk level: userItemsMap is nil")
		return *userItemsMap, nil
	}
	userIdList := lo.MapToSlice((*userItemsMap), func(id int64, item *userGroup.TransferUserItem) int64 {
		return item.UserId
	})
	userExtraResp, err := l.svcCtx.RpcCli.UserRpcClient().GetExtraInfoByUserId(l.ctx, &users.GetExtraInfoByUserIsdRequest{UserType: users.UserType_UserTypeAgent, UserIds: userIdList})
	if err != nil {
		return nil, err
	}
	if userExtraResp == nil || userExtraResp.BaseResp.Code != svcErr.Success {
		return *userItemsMap, errors.New(userExtraResp.BaseResp.Message)
	}

	extraMap := lo.SliceToMap(userExtraResp.AgentExtra, func(extra *users.AgentExtra) (int64, *users.AgentExtra) {
		return extra.UserId, extra
	})
	fiskLevelNil := int32(0)
	for _, user := range *userItemsMap {

		if user == nil {
			continue
		}
		if v, ok := extraMap[user.UserId]; !ok || v == nil {
			continue
		}

		(*userItemsMap)[user.UserId].RiskLevel = extraMap[user.UserId].RiskLevel
		if len(filter.RiskLevels) == 0 {
			continue
		}

		// 无风险条件过滤
		if (*userItemsMap)[user.UserId].RiskLevel == "" && slices.Contains(filter.RiskLevels, fiskLevelNil) {
			continue
		}

		riskLevel, err := strconv.ParseInt(user.RiskLevel, 10, 32)
		if err != nil {
			delete((*userItemsMap), user.UserId)
			logx.WithContext(l.ctx).Errorf("failed to parse risk level: %v", err)
			continue
		}
		if !slices.Contains(filter.RiskLevels, int32(riskLevel)) {
			delete((*userItemsMap), user.UserId)
		}
	}
	return *userItemsMap, nil
}

// 过滤会员银行类型
func (l *logic) FilterMemberBankTypeActivity(ctx context.Context, filter *userGroup.TransferFilter, userItemsMap *map[int64]*userGroup.TransferUserItem) (map[int64]*userGroup.TransferUserItem, error) {
	if filter == nil {
		logx.WithContext(l.ctx).Errorf("failed to filter member bank type: filter is nil")
		return nil, errors.New("filter is nil")
	}
	if userItemsMap == nil || len(*userItemsMap) == 0 {
		logx.WithContext(l.ctx).Errorf("failed to filter member bank type: userItemsMap is nil")
		return *userItemsMap, nil
	}
	userIdList := lo.MapToSlice((*userItemsMap), func(id int64, item *userGroup.TransferUserItem) int64 {
		return item.UserId
	})
	memberBankTypes, err := l.svcCtx.RpcCli.BankTypeRpcClient().ListMemberBankType(l.ctx, &userGroup.ListMemberBankTypeRequest{CompanyId: filter.CompanyId, UserIds: userIdList})
	if err != nil {
		return *userItemsMap, err
	}

	// 过滤会员列表
	memberMap := lo.SliceToMap(memberBankTypes.MemberBankTypes, func(member *userGroup.MemberBankTypeWithConfig) (int64, *userGroup.MemberBankType) {
		return member.MemberBankType.UserId, member.MemberBankType
	})
	for _, member := range *userItemsMap {
		if member == nil {
			continue
		}
		if v, ok := memberMap[member.UserId]; !ok || v == nil {
			(*userItemsMap)[member.UserId].BankType = base.DefaultBankType
		} else if member.UserId == memberMap[member.UserId].UserId {
			(*userItemsMap)[member.UserId].BankType = memberMap[member.UserId].CurrentType
		}
		if len(filter.BankTypes) == 0 {
			continue
		} else if !slices.Contains(filter.BankTypes, (*userItemsMap)[member.UserId].BankType) {
			delete((*userItemsMap), member.UserId)
		}
	}

	return *userItemsMap, nil
}

// 过滤代理银行类型
func (l *logic) FilterAgentBankTypeActivity(ctx context.Context, filter *userGroup.TransferFilter, userItemsMap *map[int64]*userGroup.TransferUserItem) (map[int64]*userGroup.TransferUserItem, error) {
	if filter == nil {
		logx.WithContext(l.ctx).Errorf("failed to filter agent bank type: filter is nil")
		return nil, errors.New("filter is nil")
	}
	if userItemsMap == nil || len(*userItemsMap) == 0 {
		logx.WithContext(l.ctx).Errorf("failed to filter agent bank type: userItemsMap is nil")
		return *userItemsMap, nil
	}
	userIdList := lo.MapToSlice((*userItemsMap), func(id int64, item *userGroup.TransferUserItem) int64 {
		return item.UserId
	})
	agentBankTypes, err := l.svcCtx.RpcCli.BankTypeRpcClient().ListAgentBankType(l.ctx, &userGroup.ListAgentBankTypeRequest{CompanyId: filter.CompanyId, UserIds: userIdList})
	if err != nil {
		return nil, err
	}

	// 过滤代理列表
	agentMap := lo.SliceToMap(agentBankTypes.AgentBankTypes, func(agent *userGroup.AgentBankTypeWithConfig) (int64, *userGroup.AgentBankType) {
		return agent.AgentBankType.UserId, agent.AgentBankType
	})
	for _, agent := range *userItemsMap {
		if agent == nil {
			continue
		}
		if v, ok := agentMap[agent.UserId]; !ok || v == nil {
			(*userItemsMap)[agent.UserId].BankType = base.DefaultBankType
		} else if agent.UserId == agentMap[agent.UserId].UserId {
			(*userItemsMap)[agent.UserId].BankType = agentMap[agent.UserId].CurrentType
		}
		if len(filter.BankTypes) == 0 {
			continue
		} else if !slices.Contains(filter.BankTypes, (*userItemsMap)[agent.UserId].BankType) {
			delete((*userItemsMap), agent.UserId)
		}
	}
	return *userItemsMap, nil
}

// 获取代理和公司信息
func (l *logic) GetAgentAndCompanyActivity(ctx context.Context, job *userGroup.TransferFilter, userItemsMap *map[int64]*userGroup.TransferUserItem) (struct {
	Useritems map[int64]*userGroup.TransferUserItem
	Company   *users.User
}, error) {
	result := struct {
		Useritems map[int64]*userGroup.TransferUserItem
		Company   *users.User
	}{
		Useritems: *userItemsMap,
		Company:   &users.User{},
	}
	if job == nil {
		logx.WithContext(l.ctx).Errorf("failed to update agent and company: job is nil")
		return result, errors.New("job is nil")
	}
	if userItemsMap == nil || len(*userItemsMap) == 0 {
		logx.WithContext(l.ctx).Errorf("failed to update agent and company: userItemsMap is nil")
		return result, nil
	}
	agentIdList := lo.MapToSlice((*userItemsMap), func(id int64, item *userGroup.TransferUserItem) int64 {
		return item.AgentId
	})
	if len(agentIdList) > 0 {
		agentIdList = base.Unique(agentIdList)
	}

	// 获取公司信息
	companyDetail, err := l.svcCtx.RpcCli.UserRpcClient().GetUserInfoByUserId(l.ctx, &users.GetUserInfoByUserIdRequest{UserId: job.CompanyId})
	if err != nil {
		return result, err
	}
	if companyDetail == nil || companyDetail.BaseResp.Code != svcErr.Success {
		return result, errors.New(companyDetail.BaseResp.Message)
	}
	if companyDetail.User == nil {
		return result, errors.New("companyDetail.User is nil")
	}
	result.Company = companyDetail.User
	// 获取代理信息
	agentsResp, err := l.svcCtx.RpcCli.UserRpcClient().ListUser(l.ctx, &users.ListUserRequest{UserId: agentIdList})
	if err != nil {
		return result, err
	}
	if agentsResp == nil || agentsResp.BaseResp.Code != svcErr.Success {
		return result, errors.New(agentsResp.BaseResp.Message)
	}
	if len(agentsResp.UserList) == 0 {
		return result, errors.New("agentsResp.UserList is nil")
	}

	// 获取一级代理信息
	agentLevelOnes, err := l.getUplineAgent(agentsResp.UserList, int32(users.AgentLevel_AgentLevelOne))
	if err != nil {
		return result, err
	}

	agentsMap := lo.SliceToMap(agentsResp.UserList, func(agent *users.User) (int64, *users.User) {
		return agent.Id, agent
	})
	for _, user := range *userItemsMap {
		if user == nil {
			continue
		}
		if v, ok := agentsMap[user.AgentId]; !ok || v == nil || (*userItemsMap)[user.UserId] == nil {
			continue
		}
		(*userItemsMap)[user.UserId].AgentAccount = agentsMap[user.AgentId].Account
		(*userItemsMap)[user.UserId].CompanyAccount = companyDetail.User.Account
		(*userItemsMap)[user.UserId].CompanyName = companyDetail.User.NickName

		if agentLevelOnes == nil {
			continue
		}
		if v, ok := agentLevelOnes[user.AgentId]; ok && v != nil {
			(*userItemsMap)[user.UserId].FirstAgentId = agentLevelOnes[user.AgentId].Id
			(*userItemsMap)[user.UserId].FirstAgentAccount = agentLevelOnes[user.AgentId].Account
		}
	}
	result.Company = companyDetail.User
	result.Useritems = *userItemsMap
	return result, nil
}

func (l *logic) getUplineAgent(userList []*users.User, agentLevel int32) (map[int64]*users.User, error) {
	if len(userList) == 0 || userList == nil {
		return nil, nil
	}
	if agentLevel <= 0 {
		return nil, errors.New("agentLevel is invalid")
	}

	targetLevelAgentIds := make([]int64, 0, len(userList))
	targetLevelAgentMap := make(map[int64]*users.User)
	targetLevelUserIdMap := make(map[int64]int64)
	for _, user := range userList {
		if user == nil {
			continue
		}
		if user.AgentLevel == agentLevel {
			targetLevelAgentMap[user.Id] = user
		}
		// 判断代理数组长度是否大于目标代理层级+AgentsArrayMinLength
		if len(user.Agents) >= int(agentLevel)+base.AgentsArrayMinLength {
			targetLevelAgentIds = append(targetLevelAgentIds, user.Agents[agentLevel+1])
			targetLevelUserIdMap[user.Id] = user.Agents[agentLevel+1]
		}
	}
	targetLevelAgentIds = base.Unique(targetLevelAgentIds)
	if len(targetLevelAgentIds) == 0 {
		return nil, nil
	}
	targetLevelAgentIds = base.Unique(targetLevelAgentIds)
	uplineAgentResp, err := l.svcCtx.RpcCli.UserRpcClient().ListUser(l.ctx, &users.ListUserRequest{UserId: targetLevelAgentIds})
	if err != nil {
		return nil, err
	}
	if uplineAgentResp == nil || uplineAgentResp.BaseResp.Code != svcErr.Success {
		return nil, errors.New(uplineAgentResp.BaseResp.Message)
	}
	if len(uplineAgentResp.UserList) == 0 {
		return nil, nil
	}
	uplineAgentMap := lo.SliceToMap(uplineAgentResp.UserList, func(user *users.User) (int64, *users.User) {
		return user.Id, user
	})

	for _, user := range userList {
		if user == nil || targetLevelAgentMap[user.Id] != nil {
			continue
		}
		if v, ok := targetLevelUserIdMap[user.Id]; ok && v != 0 {
			if uplineAgentMap[v] == nil {
				continue
			}
			targetLevelAgentMap[user.Id] = uplineAgentMap[v]
		}
	}

	return targetLevelAgentMap, nil
}

// 获取余额和充值提现信息
func (l *logic) GetBalanceAndCashFlowActivity(ctx context.Context, defaultCurrency string, filter *userGroup.TransferFilter, userItemsMap *map[int64]*userGroup.TransferUserItem) (map[int64]*userGroup.TransferUserItem, error) {
	if filter == nil {
		logx.WithContext(l.ctx).Errorf("failed to filter users account and cashflow: filter is nil")
		return nil, errors.New("filter is nil")
	}
	if userItemsMap == nil || len(*userItemsMap) == 0 {
		logx.WithContext(l.ctx).Errorf("failed to filter users account and cashflow: userItemsMap is nil")
		return *userItemsMap, nil
	}

	userIds := lo.MapToSlice(*userItemsMap, func(id int64, item *userGroup.TransferUserItem) int64 {
		return item.UserId
	})
	depositReqParam := &cashFlow.SumDepositAmountByUserIdsRequest{
		Currency: defaultCurrency,
		UserIds:  userIds,
	}
	if filter.DepositStartTime != nil {
		depositReqParam.CreateTimeStart = *filter.DepositStartTime
	}
	if filter.DepositEndTime != nil {
		depositReqParam.CreateTimeEnd = *filter.DepositEndTime
	}

	depositResp, err := l.svcCtx.RpcCli.CashFlowRpcClient().SumDepositAmountByUserIds(l.ctx, depositReqParam)
	if err != nil {
		return nil, err
	}
	if depositResp.BaseResp.Code != svcErr.Success {
		return nil, errors.New(depositResp.BaseResp.Message)
	}
	logx.WithContext(l.ctx).Infof("============GetBalanceAndCashFlowActivity============= req: %v depositResp: %v", depositReqParam, depositResp.Sum)

	depositMap := depositResp.Sum

	for _, item := range *userItemsMap {
		if item == nil {
			continue
		}

		// SumDepositAmountByUserIds接口只返回有充值记录的sum，所以只有过滤条件不为空且最小值不为0的情况才需要删除此userId
		sum, ok := depositMap[item.UserId]
		if !ok &&
			(filter.DepositStartTime != nil && filter.DepositEndTime != nil) &&
			(filter.TotalDepositLt != nil && filter.TotalDepositGt != nil) && *filter.TotalDepositGt != "0" {
			delete((*userItemsMap), item.UserId)
			continue
		}

		(*userItemsMap)[item.UserId].DepositAmount = sum

		if filter.TotalDepositLt != nil && filter.TotalDepositGt != nil {
			isGt, err := base.CompareStringNumbers(*filter.TotalDepositGt, sum)
			if err != nil {
				return nil, err
			}
			isLt, err := base.CompareStringNumbers(*filter.TotalDepositLt, sum)
			if err != nil {
				return nil, err
			}

			if isGt > 0 || isLt < 0 {
				logx.WithContext(l.ctx).Infof("===============banktype transfer SumAmountForDeposit out of range delete============= %v", item.UserId)
				delete((*userItemsMap), item.UserId)
			}
		}
	}

	if len(*userItemsMap) == 0 {
		return *userItemsMap, nil
	}

	userIds = lo.MapToSlice(*userItemsMap, func(id int64, item *userGroup.TransferUserItem) int64 {
		return item.UserId
	})

	withdrawalResp, err := l.svcCtx.RpcCli.CashFlowRpcClient().SumWithdrawAmountByUserIds(l.ctx, &cashFlow.SumWithdrawAmountByUserIdsRequest{Currency: defaultCurrency, UserIds: userIds})
	if err != nil {
		return nil, err
	}
	if withdrawalResp.BaseResp.Code != svcErr.Success {
		return nil, errors.New(withdrawalResp.BaseResp.Message)
	}
	logx.WithContext(l.ctx).Infof("=================GetBalanceAndCashFlowActivity================ req: %v withdrawalResp: %+v", userIds, withdrawalResp.Sum)

	for userId, sum := range withdrawalResp.Sum {
		if sum == "" {
			continue
		}
		if (*userItemsMap)[userId] == nil {
			continue
		}
		(*userItemsMap)[userId].WithdrawAmount = sum
	}

	if len(*userItemsMap) == 0 {
		return *userItemsMap, nil
	}

	reqParams := &finance.BatchListUserWalletRequest{Currency: defaultCurrency, UserIdList: lo.MapToSlice(*userItemsMap, func(id int64, item *userGroup.TransferUserItem) int64 {
		return item.UserId
	})}

	res, err := l.svcCtx.RpcCli.FinanceRpcClient().BatchListUserWallet(l.ctx, reqParams)
	if err != nil {
		return nil, err
	}
	if res.BaseResp.Code != svcErr.Success {
		return nil, errors.New(res.BaseResp.Message)
	}

	logx.WithContext(l.ctx).Infof("==========banktype transfer UserWallet===========: req: %v ret: %v", reqParams, res.WalletList)

	for _, item := range res.WalletList {
		if item == nil {
			continue
		}
		if item.Currency == defaultCurrency && item.Type == finance.WalletType_Cash {
			(*userItemsMap)[item.UserId].Balance = item.Amount
		}
	}

	totalDepositMap := make(map[int64]string)
	if filter.DepositStartTime != nil && filter.DepositEndTime != nil && len(*userItemsMap) > 0 {
		userIds := lo.MapToSlice(*userItemsMap, func(id int64, item *userGroup.TransferUserItem) int64 {
			return item.UserId
		})

		depositResp, err := l.svcCtx.RpcCli.CashFlowRpcClient().SumDepositAmountByUserIds(l.ctx, &cashFlow.SumDepositAmountByUserIdsRequest{UserIds: userIds, Currency: defaultCurrency})
		if err != nil {
			return nil, err
		}
		if depositResp.BaseResp.Code != svcErr.Success {
			return nil, errors.New(depositResp.BaseResp.Message)
		}

		logx.WithContext(l.ctx).Infof("=============GetBalanceAndCashFlowActivity=========== depositResp: %+v", depositResp.Sum)

		totalDepositMap = depositResp.Sum
	}

	for key, item := range *userItemsMap {
		if item == nil {
			logx.WithContext(l.ctx).Infof("===============banktype transfer SumAmountForDeposit nil item delete============= %v", item.UserId)
			delete((*userItemsMap), key)
		}
		sum, ok := totalDepositMap[key]
		if ok {
			(*userItemsMap)[key].DepositAmount = sum
		}
		if (*userItemsMap)[key].Balance == "" {
			(*userItemsMap)[key].Balance = "0"
		}
		if (*userItemsMap)[key].DepositAmount == "" {
			(*userItemsMap)[key].DepositAmount = "0"
		}
		if (*userItemsMap)[key].WithdrawAmount == "" {
			(*userItemsMap)[key].WithdrawAmount = "0"
		}
	}
	return *userItemsMap, nil
}

// 批量创建用户项
func (l *logic) BatchCreateUserItemActivity(ctx context.Context, jobId int64, userItems *[]*userGroup.TransferUserItem) error {
	if len(*userItems) == 0 {
		logx.WithContext(l.ctx).Errorf("failed to create user items: userItems is nil")
		return nil
	}
	resp, err := l.svcCtx.RpcCli.BankTypeRpcClient().BatchCreateBankTypeTransferUserItem(l.ctx, &userGroup.BatchCreateBankTypeTransferUserItemRequest{JobId: jobId, Items: *userItems})
	if err != nil {
		return err
	}
	if resp.BaseResp.Code != svcErr.Success {
		return errors.New(resp.BaseResp.Message)
	}

	return nil
}

// 回滚用户项
func (l *logic) RollbackUserItemActivity(ctx context.Context, jobId int64) error {
	deleteResp, err := l.svcCtx.RpcCli.BankTypeRpcClient().DeleteBankTypeTransferUserItem(l.ctx, &userGroup.DeleteBankTypeTransferUserItemRequest{JobId: jobId})
	if err != nil {
		return err
	}
	if deleteResp.BaseResp.Code != svcErr.Success {
		return errors.New(deleteResp.BaseResp.Message)
	}
	return nil
}

// 更新工单状态
func (l *logic) UpdateJobStatusActivity(jobID int64, status userGroup.TransferJobStatus, remark string) error {
	res, err := l.svcCtx.RpcCli.BankTypeRpcClient().UpdateTransferJobStatus(l.ctx, &userGroup.UpdateTransferJobStatusRequest{
		JobId:  jobID,
		Status: status,
		Remark: remark,
	})
	if err != nil {
		return err
	} else if res.BaseResp.Code != svcErr.Success {
		return errors.New(res.BaseResp.Message)
	}
	return nil
}

// tryUpgrade 升级判断：达标则写入目标并返回true（代理单级升级）
func tryUpgrade(info *userInfo, upgrade map[ClassifyMapKey][]ClassifyMapItem) bool {
	if info.isSkipClassification {
		return false
	}

	var (
		currentConfigId   = info.currentConfigId
		currentConfigType = info.currentConfigType
	)

	key := ClassifyMapKey{
		SourceConfigId: currentConfigId,
		SourceType:     currentConfigType,
	}
	items, ok := upgrade[key]
	if !ok {
		return false
	}

	var best *ClassifyMapItem
	for _, item := range items {
		if info.RollingDepositAmount.GreaterThanOrEqual(item.ThresholdAmount) {

			if best == nil || item.ThresholdAmount.GreaterThan(best.ThresholdAmount) {
				best = &item
			}
		}
	}

	if best == nil {
		return false
	}

	currentConfigId = best.TargetConfigId
	currentConfigType = best.TargetType

	if currentConfigId != info.currentConfigId && currentConfigType != info.currentConfigType {
		info.targetConfigId = currentConfigId
		info.targetConfigType = currentConfigType
		return true
	}

	return false
}

func tryUpgradeMember(info *userInfo, upgrade map[ClassifyMapKey][]ClassifyMapItem) bool {
	if info.isSkipClassification {
		return false
	}

	var (
		needUpgrade       = false
		currentConfigId   = info.currentConfigId
		currentConfigType = info.currentConfigType
		upgradedMap       = make(map[ClassifyMapKey]bool)
	)
	for {
		key := ClassifyMapKey{SourceConfigId: currentConfigId, SourceType: currentConfigType}
		items, ok := upgrade[key]
		if !ok || len(items) == 0 {
			break
		}

		// 规则已按 ThresholdAmount 升序，取满足 amount >= threshold 的最大 threshold 对应目标
		var best *ClassifyMapItem
		for i := range items {
			if info.RollingDepositAmount.GreaterThanOrEqual(items[i].ThresholdAmount) {
				best = &items[i]
			}
		}
		if best == nil || (currentConfigType == best.TargetType) || upgradedMap[ClassifyMapKey{SourceConfigId: best.TargetConfigId, SourceType: best.TargetType}] {
			break
		}

		needUpgrade = true
		info.targetConfigId = best.TargetConfigId
		info.targetConfigType = best.TargetType
		currentConfigId = best.TargetConfigId
		currentConfigType = best.TargetType
		upgradedMap[ClassifyMapKey{SourceConfigId: currentConfigId, SourceType: currentConfigType}] = true
	}

	return needUpgrade
}

// tryDowngradeMember 会员跨级降级：仅按当前档位 key 查表，取金额仍可达的最高档；若金额低于所有档则取最低档
func tryDowngradeMember(info *userInfo, downgrade []ClassifyMapItem) bool {
	if info.isSkipClassification {
		return false
	}

	var (
		needDowngrade = false
	)

	slices.SortFunc(downgrade, func(a, b ClassifyMapItem) int {
		return a.ThresholdAmount.Cmp(b.ThresholdAmount)
	})

	var dest *ClassifyMapItem
	for _, item := range downgrade {
		if info.RollingDepositAmount.GreaterThanOrEqual(item.ThresholdAmount) {
			needDowngrade = true
			dest = &item
		}
	}

	if dest != nil && info.targetConfigId != dest.TargetConfigId && info.targetConfigType != dest.TargetType {
		info.targetConfigId = dest.TargetConfigId
		info.targetConfigType = dest.TargetType
	}

	if dest == nil && len(downgrade) > 0 && info.currentConfigType != base.DefaultBankType {
		info.targetConfigId = downgrade[0].TargetConfigId
		info.targetConfigType = downgrade[0].TargetType
	}

	return needDowngrade
}

// tryDowngrade 降级判断：未达标则写入目标并返回true
func tryDowngrade(info *userInfo, downgrade []ClassifyMapItem) bool {
	if info.isSkipClassification {
		return false
	}
	var (
		needDowngrade     = false
		currentConfigId   = info.currentConfigId
		currentConfigType = info.currentConfigType
	)

	downgradeMap := lo.SliceToMap(downgrade, func(item ClassifyMapItem) (ClassifyMapKey, ClassifyMapItem) {
		return ClassifyMapKey{SourceConfigId: item.TargetConfigId, SourceType: item.TargetType}, item
	})
	currentItem, ok := downgradeMap[ClassifyMapKey{SourceConfigId: currentConfigId, SourceType: currentConfigType}]
	if !ok {
		return false
	}

	slices.SortFunc(downgrade, func(a, b ClassifyMapItem) int {
		return a.ThresholdAmount.Cmp(b.ThresholdAmount)
	})

	var dest *ClassifyMapItem
	for _, item := range downgrade {
		if info.RollingDepositAmount.GreaterThanOrEqual(item.ThresholdAmount) && currentItem.ThresholdAmount.GreaterThanOrEqual(item.ThresholdAmount) {
			dest = &item
			continue
		}
		break
	}

	if dest != nil && info.targetConfigId != dest.TargetConfigId && info.targetConfigType != dest.TargetType {
		info.targetConfigId = dest.TargetConfigId
		info.targetConfigType = dest.TargetType
	}

	if len(downgrade) == 0 {
		return false
	}

	lowestItem := downgrade[0]
	if dest == nil && currentItem.ThresholdAmount.GreaterThan(decimal.Zero) {
		if lowestItem.TargetType == currentItem.TargetType {
			return false
		}
		info.targetConfigId = lowestItem.TargetConfigId
		info.targetConfigType = lowestItem.TargetType
	}

	return needDowngrade
}

// persistRolling 统一持久化滚动窗口（首日/每日皆用）
func persistRolling(ctx context.Context, rpcCli *svc.RpcClient, info *userInfo) error {
	logx.WithContext(ctx).Infof("persistRolling req(%+v)", info)
	if info.currentConfigType == info.targetConfigType {
		logx.WithContext(ctx).Infof("persistRolling currentConfigType is same as targetConfigType, skip persistRolling %+v", info)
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
