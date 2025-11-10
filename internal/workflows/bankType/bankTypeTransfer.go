package bankType

import (
	"errors"
	"slices"
	"strconv"
	"time"

	"git.168tzi.com/cash/common/protocol/cashFlow"
	"git.168tzi.com/cash/common/protocol/finance"
	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/cronjob/base"
	internalTemporal "git.168tzi.com/cash/cronjob/internal/workflows/temporal"
	"github.com/samber/lo"
	"github.com/zeromicro/go-zero/core/logx"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// 银行类型调动过滤工作流
func (l *logic) ExecuteTransferFilterJobWorkflow(ctx workflow.Context, req *userGroup.TransferJob) error {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 1,
		},
	})
	ctx = workflow.WithChildOptions(ctx, internalTemporal.DefaultChildWorkflowOptions())
	logger := workflow.GetLogger(ctx)
	logger.Info("ExecuteTransferFilterJobWorkflow start", "req", req)
	if req == nil {
		logger.Error("ExecuteTransferFilterJobWorkflow req is nil")
		return errors.New("req is nil")
	}
	if req.Filter == nil {
		logger.Error("ExecuteTransferFilterJobWorkflow filter is nil")
		return errors.New("filter is nil")
	}

	err := workflow.ExecuteActivity(ctx, l.ExcuteFilter, req).Get(ctx, nil)
	if err != nil {
		logger.Error("ExecuteTransferFilterJobWorkflow execute filter failed", "error", err)
		return err
	}
	logger.Info("ExecuteTransferFilterJobWorkflow end")
	return nil
}

// 银行类型调度执行工作流
func (l *logic) BankTypeTransferJobWorkflow(ctx workflow.Context, req *userGroup.SaveTransferJobResultRequest) error {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 1,
		},
	})
	ctx = workflow.WithChildOptions(ctx, internalTemporal.DefaultChildWorkflowOptions())
	logger := workflow.GetLogger(ctx)
	logger.Info("BankTypeTransferJobWorkflow start", "req", req)
	if req == nil {
		logger.Error("BankTypeTransferJobWorkflow req is nil")
		return errors.New("req is nil")
	}
	var transferJob *userGroup.TransferJob
	if err := workflow.ExecuteActivity(ctx, l.GetTransferJobActivity, req.JobId).Get(ctx, &transferJob); err != nil {
		logger.Error("BankTypeTransferJobWorkflow get transfer job failed", "error", err)
		return err
	}
	if transferJob != nil && transferJob.UserType == int32(users.UserType_UserTypeMember) {
		return workflow.ExecuteActivity(ctx, l.MemberBankTypeTransferExcute, req).Get(ctx, nil)
	} else if transferJob != nil && transferJob.UserType == int32(users.UserType_UserTypeAgent) {
		return workflow.ExecuteActivity(ctx, l.AgentBankTypeTransferExcute, req).Get(ctx, nil)
	}
	logger.Info("BankTypeTransferJobWorkflow end")
	return nil
}

// 会员银行类型调动
func (l *logic) MemberBankTypeTransferExcute(req *userGroup.SaveTransferJobResultRequest) error {
	if req == nil {
		logx.WithContext(l.ctx).Errorf("failed to execute member bank type transfer: req is nil")
		return errors.New("req is nil")
	}
	resp, err := l.svcCtx.RpcCli.BankTypeRpcClient().BatchSaveMemberBankTypeTransferUserItem(l.ctx, &userGroup.BatchSaveMemberBankTypeTransferUserItemRequest{
		JobId:    req.JobId,
		UserIds:  req.UserIds,
		BankType: req.BankType,
	})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("failed to batch save member bank type transfer user item: err(%+v)", err)
		return nil
	}
	if resp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("failed to batch save member bank type transfer user item: %v", resp.BaseResp.Message)
		return nil
	}
	return nil
}

// 代理银行类型调动
func (l *logic) AgentBankTypeTransferExcute(req *userGroup.SaveTransferJobResultRequest) error {
	resp, err := l.svcCtx.RpcCli.BankTypeRpcClient().BatchSaveAgentBankTypeTransferUserItem(l.ctx, &userGroup.BatchSaveAgentBankTypeTransferUserItemRequest{
		JobId:    req.JobId,
		UserIds:  req.UserIds,
		BankType: req.BankType,
	})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("failed to batch save agent bank type transfer user item: err(%+v)", err)
		return nil
	}
	if resp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("failed to batch save agent bank type transfer user item: %v", resp.BaseResp.Message)
		return nil
	}
	return nil
}

func (l *logic) ExcuteFilter(req *userGroup.TransferJob) error {
	var err error
	// 1.检查工单状态
	job, err := l.svcCtx.RpcCli.BankTypeRpcClient().GetTransferJobDetail(l.ctx, &userGroup.GetTransferJobDetailRequest{JobId: req.Filter.JobId})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("failed to get job detail from rpc: %v", err)
		l.updateJobStatus(req.Filter.JobId, userGroup.TransferJobStatus_TransferJobSystemFailed, "failed to get job detail from rpc")
		return nil
	}
	if job.BaseResp == nil || job.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("failed to get job detail from rpc: %v", job.BaseResp.Message)
		l.updateJobStatus(req.Filter.JobId, userGroup.TransferJobStatus_TransferJobSystemFailed, "failed to get job detail from rpc")
		return nil
	}
	if job.Job != nil {
		if job.Job.Status == userGroup.TransferJobStatus_TransferJobCompleted || job.Job.Status == userGroup.TransferJobStatus_TransferJobCanceled {
			logx.WithContext(l.ctx).Infof("job(%d) is completed or canceled, skip filter job", req.Filter.JobId)
			return nil
		}
	}

	req.Filter.CompanyId = req.CompanyId
	if req.UserType == int32(users.UserType_UserTypeMember) {
		err = l.filterMember(req)
	} else if req.UserType == int32(users.UserType_UserTypeAgent) {
		err = l.filterAgent(req)
	}
	return err
}

func (l *logic) filterMember(req *userGroup.TransferJob) error {
	var (
		err          error
		total        int64
		userItemsMap map[int64]*userGroup.TransferUserItem
	)
	page := &users.Pagination{Page: 1, PageSize: 200}
	rollback := false
	for {
		userItemsMap, total, err = l.filterMemberListByBase(req.Filter, page)
		if err != nil {
			logx.WithContext(l.ctx).Errorf("failed to filter user list: %v", err)
			l.updateJobStatus(req.Filter.JobId, userGroup.TransferJobStatus_TransferJobSystemFailed, "failed to filter user list")
			rollback = true
			break
		}
		if userItemsMap == nil {
			break
		}
		err = l.excuteFilter(req, &userItemsMap)
		if err != nil {
			logx.WithContext(l.ctx).Errorf("failed to filter user list: %v", err)
			l.updateJobStatus(req.Filter.JobId, userGroup.TransferJobStatus_TransferJobSystemFailed, "failed to filter user list")
			rollback = true
			break
		}

		// 判断是否最后一页
		start := int64((page.Page - 1) * page.PageSize)
		if start+int64(len(userItemsMap)) >= total {
			// 已经处理完最后一页
			break
		}
		page.Page++
		//TODO: 删除debug日志
		logx.WithContext(l.ctx).Infof("filter job completed for job(%d) total user(%d)", req.Filter.JobId, len(userItemsMap))
	}

	if rollback {
		return l.rollbackMembers(req.Filter.JobId)
	}
	return nil
}

func (l *logic) rollbackMembers(jobId int64) error {
	deleteResp, err := l.svcCtx.RpcCli.BankTypeRpcClient().DeleteBankTypeTransferUserItem(l.ctx, &userGroup.DeleteBankTypeTransferUserItemRequest{JobId: jobId})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("failed to delete user items: %v", err)
		return err
	}
	if deleteResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("failed to delete user items: %v", deleteResp.BaseResp.Message)
		return errors.New(deleteResp.BaseResp.Message)
	}
	return nil
}

func (l *logic) filterAgent(req *userGroup.TransferJob) error {
	var (
		err          error
		userItemsMap map[int64]*userGroup.TransferUserItem
	)
	userItemsMap, err = l.filterAgentListByBase(req.Filter)

	if userItemsMap == nil {
		l.updateJobStatus(req.Filter.JobId, userGroup.TransferJobStatus_TransferJobCompleted, "no user to transfer")
		return nil
	}
	if err != nil {
		logx.WithContext(l.ctx).Errorf("failed to filter user list: %v", err)
		l.updateJobStatus(req.Filter.JobId, userGroup.TransferJobStatus_TransferJobSystemFailed, "failed to filter user list")
		return nil
	}
	//TODO: 删除debug日志
	logx.WithContext(l.ctx).Infof("filter job completed for job(%d) total user(%d)", req.Filter.JobId, len(userItemsMap))

	return l.excuteFilter(req, &userItemsMap)
}

func (l *logic) excuteFilter(req *userGroup.TransferJob, userItemsMap *map[int64]*userGroup.TransferUserItem) error {
	// 2.根据risk_level筛选用户
	err := l.filterRiskLevel(req.Filter, userItemsMap)
	if err != nil {
		l.updateJobStatus(req.Filter.JobId, userGroup.TransferJobStatus_TransferJobSystemFailed, "failed to filter user risk level")
		return nil
	}
	//TODO: 删除debug日志
	logx.WithContext(l.ctx).Infof("filter risk level completed for job(%d) total user(%d)", req.Filter.JobId, len(*userItemsMap))

	// 3.根据bank_type筛选用户
	if req.UserType == int32(users.UserType_UserTypeMember) {
		err = l.filterMemberBankType(req.Filter, userItemsMap)
	} else if req.UserType == int32(users.UserType_UserTypeAgent) {
		err = l.filterAgentBankType(req.Filter, userItemsMap)
	}
	if err != nil {
		l.updateJobStatus(req.Filter.JobId, userGroup.TransferJobStatus_TransferJobSystemFailed, "failed to filter user bank type")
		return nil
	}
	//TODO: 删除debug日志
	logx.WithContext(l.ctx).Infof("filter bank type completed for job(%d) total user(%d)", req.Filter.JobId, len(*userItemsMap))

	// 6. 填充代理信息和公司信息
	company, err := l.updateAgentAndCompany(req.Filter, userItemsMap)
	if err != nil {
		l.updateJobStatus(req.Filter.JobId, userGroup.TransferJobStatus_TransferJobSystemFailed, "failed to filter agent and company")
		return nil
	}
	//TODO: 删除debug日志
	logx.WithContext(l.ctx).Infof("filter agent and company completed for job(%d) total user(%d)", req.Filter.JobId, len(*userItemsMap))

	// 7. 填充用户账户和现金流信息
	err = l.filterUsersAccountAndCashflow(company.DefaultCurrency, req.Filter, userItemsMap)
	if err != nil {
		l.updateJobStatus(req.Filter.JobId, userGroup.TransferJobStatus_TransferJobSystemFailed, "failed to filter users account and cashflow")
		return nil
	}
	//TODO: 删除debug日志
	logx.WithContext(l.ctx).Infof("filter users account and cashflow completed for job(%d) total user(%d)", req.Filter.JobId, len(*userItemsMap))

	// 8. 创建用户项记录
	userItems := lo.MapToSlice(*userItemsMap, func(id int64, item *userGroup.TransferUserItem) *userGroup.TransferUserItem {
		return item
	})
	resp, err := l.svcCtx.RpcCli.BankTypeRpcClient().BatchCreateBankTypeTransferUserItem(l.ctx, &userGroup.BatchCreateBankTypeTransferUserItemRequest{JobId: req.Filter.JobId, Items: userItems})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("failed to create user items: %v", err)
		l.updateJobStatus(req.Filter.JobId, userGroup.TransferJobStatus_TransferJobSystemFailed, "failed to create user items")
		return nil
	}
	if resp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("failed to create user items: %v", resp.BaseResp.Message)
		l.updateJobStatus(req.Filter.JobId, userGroup.TransferJobStatus_TransferJobSystemFailed, resp.BaseResp.Message)
		return nil
	}
	//TODO: 删除debug日志
	logx.WithContext(l.ctx).Infof("filter job completed for job(%d) total user(%d)", req.Filter.JobId, len(userItems))
	l.updateJobStatus(req.Filter.JobId, userGroup.TransferJobStatus_TransferJobCompleted, "filter job completed")
	return nil
}

func (l *logic) filterMemberListByBase(filter *userGroup.TransferFilter, page *users.Pagination) (map[int64]*userGroup.TransferUserItem, int64, error) {
	if filter == nil {
		logx.WithContext(l.ctx).Errorf("failed to filter member list by base: filter is nil")
		return nil, 0, errors.New("filter is nil")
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
		logx.WithContext(l.ctx).Errorf("failed to list all members: %v", err)
		return nil, 0, err
	}
	if memberResp == nil || memberResp.BaseResp == nil || memberResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("failed to list all members: %v", memberResp.BaseResp.Message)
		return nil, 0, err
	}
	if len(memberResp.Members) == 0 {
		return nil, 0, err
	}

	userItemsMap := make(map[int64]*userGroup.TransferUserItem, len(memberResp.Members))
	for _, member := range memberResp.Members {
		if member == nil {
			continue
		}
		userItemsMap[member.User.Id] = &userGroup.TransferUserItem{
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
	return userItemsMap, memberResp.Pagination.Total, err
}

func (l *logic) filterAgentListByBase(filter *userGroup.TransferFilter) (map[int64]*userGroup.TransferUserItem, error) {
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
		logx.WithContext(l.ctx).Errorf("failed to list all agents: %v", err)
		return nil, err
	}
	if agentResp == nil || agentResp.BaseResp == nil || agentResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("failed to list all agents: %v", agentResp.BaseResp.Message)
		return nil, err
	}
	if len(agentResp.Agents) == 0 {
		return nil, err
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
	return userItemsMap, err
}

func (l *logic) filterRiskLevel(filter *userGroup.TransferFilter, userItemsMap *map[int64]*userGroup.TransferUserItem) error {
	if filter == nil {
		logx.WithContext(l.ctx).Errorf("failed to filter risk level: filter is nil")
		return errors.New("filter is nil")
	}
	if userItemsMap == nil || len(*userItemsMap) == 0 {
		logx.WithContext(l.ctx).Errorf("failed to filter risk level: userItemsMap is nil")
		return nil
	}
	userIdList := lo.MapToSlice((*userItemsMap), func(id int64, item *userGroup.TransferUserItem) int64 {
		return item.UserId
	})
	userExtraResp, err := l.svcCtx.RpcCli.UserRpcClient().GetExtraInfoByUserId(l.ctx, &users.GetExtraInfoByUserIsdRequest{UserIds: userIdList})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("failed to list user with extra: %v", err)
		return err
	}
	if userExtraResp == nil || userExtraResp.BaseResp == nil || userExtraResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("failed to list user with extra: %v", userExtraResp.BaseResp.Message)
		return err
	}

	extraMap := lo.SliceToMap(userExtraResp.ExtraInfos, func(extra *users.MemberExtra) (int64, *users.MemberExtra) {
		return extra.UserId, extra
	})
	for _, user := range *userItemsMap {
		if user == nil {
			continue
		}
		if v, ok := extraMap[user.UserId]; !ok || v == nil {
			continue
		}

		(*userItemsMap)[user.UserId].RiskLevel = extraMap[user.UserId].RiskLevel

		if len(filter.RiskLevels) == 0 || (*userItemsMap)[user.UserId].RiskLevel == "" {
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
	return nil
}

func (l *logic) filterMemberBankType(filter *userGroup.TransferFilter, userItemsMap *map[int64]*userGroup.TransferUserItem) error {
	if filter == nil {
		logx.WithContext(l.ctx).Errorf("failed to filter member bank type: filter is nil")
		return errors.New("filter is nil")
	}
	if userItemsMap == nil || len(*userItemsMap) == 0 {
		logx.WithContext(l.ctx).Errorf("failed to filter member bank type: userItemsMap is nil")
		return nil
	}
	userIdList := lo.MapToSlice((*userItemsMap), func(id int64, item *userGroup.TransferUserItem) int64 {
		return item.UserId
	})
	memberBankTypes, err := l.svcCtx.RpcCli.BankTypeRpcClient().ListMemberBankType(l.ctx, &userGroup.ListMemberBankTypeRequest{CompanyId: filter.CompanyId, UserIds: userIdList})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("failed to query member bank types for job %d: %v", filter.JobId, err)
		return nil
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
			continue
		}
		if member.UserId == memberMap[member.UserId].UserId {
			(*userItemsMap)[member.UserId].BankType = memberMap[member.UserId].CurrentType
		} else {
			(*userItemsMap)[member.UserId].BankType = base.DefaultBankType
		}
		if len(filter.BankTypes) == 0 {
			continue
		} else if !slices.Contains(filter.BankTypes, (*userItemsMap)[member.UserId].BankType) {
			delete((*userItemsMap), member.UserId)
		}
	}

	return nil
}

func (l *logic) filterAgentBankType(filter *userGroup.TransferFilter, userItemsMap *map[int64]*userGroup.TransferUserItem) error {
	if filter == nil {
		logx.WithContext(l.ctx).Errorf("failed to filter agent bank type: filter is nil")
		return errors.New("filter is nil")
	}
	if userItemsMap == nil || len(*userItemsMap) == 0 {
		logx.WithContext(l.ctx).Errorf("failed to filter agent bank type: userItemsMap is nil")
		return nil
	}
	userIdList := lo.MapToSlice((*userItemsMap), func(id int64, item *userGroup.TransferUserItem) int64 {
		return item.UserId
	})
	agentBankTypes, err := l.svcCtx.RpcCli.BankTypeRpcClient().ListAgentBankType(l.ctx, &userGroup.ListAgentBankTypeRequest{CompanyId: filter.CompanyId, UserIds: userIdList})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("failed to query agent bank types for job %d: %v", filter.JobId, err)
		return nil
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
			continue
		}
		if agent.UserId == agentMap[agent.UserId].UserId {
			(*userItemsMap)[agent.UserId].BankType = agentMap[agent.UserId].CurrentType
		} else {
			(*userItemsMap)[agent.UserId].BankType = base.DefaultBankType
		}
		if len(filter.BankTypes) == 0 {
			continue
		} else if !slices.Contains(filter.BankTypes, (*userItemsMap)[agent.UserId].BankType) {
			delete((*userItemsMap), agent.UserId)
		}
	}
	return nil
}

func (l *logic) updateAgentAndCompany(job *userGroup.TransferFilter, userItemsMap *map[int64]*userGroup.TransferUserItem) (*users.User, error) {
	if job == nil {
		logx.WithContext(l.ctx).Errorf("failed to update agent and company: job is nil")
		return nil, errors.New("job is nil")
	}
	if userItemsMap == nil || len(*userItemsMap) == 0 {
		logx.WithContext(l.ctx).Errorf("failed to update agent and company: userItemsMap is nil")
		return nil, nil
	}
	agentIdList := lo.MapToSlice((*userItemsMap), func(id int64, item *userGroup.TransferUserItem) int64 {
		return item.AgentId
	})

	// 获取公司信息
	companyDetail, err := l.svcCtx.RpcCli.UserRpcClient().GetUserInfoByUserId(l.ctx, &users.GetUserInfoByUserIdRequest{UserId: job.CompanyId})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("failed to get company details: %v", err)
		return nil, err
	}
	if companyDetail == nil || companyDetail.BaseResp == nil || companyDetail.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("failed to get company details: %v", companyDetail.BaseResp.Message)
		return nil, errors.New(companyDetail.BaseResp.Message)
	}
	if companyDetail.User == nil {
		logx.WithContext(l.ctx).Errorf("failed to get company details: companyDetail.User is nil")
		return nil, nil
	}

	// 获取代理信息
	agentsResp, err := l.svcCtx.RpcCli.UserRpcClient().ListUser(l.ctx, &users.ListUserRequest{UserId: agentIdList})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("failed to list agents: %v", err)
		return nil, err
	}
	if agentsResp == nil || agentsResp.BaseResp == nil || agentsResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("failed to list agents: %v", agentsResp.BaseResp.Message)
		return nil, errors.New(agentsResp.BaseResp.Message)
	}
	if agentsResp.UserList == nil {
		logx.WithContext(l.ctx).Errorf("failed to list agents: agentsResp.UserList is nil")
		return nil, nil
	}

	// 获取一级代理信息
	agentLevelOnes, err := l.getUplineAgent(agentsResp.UserList, int32(users.AgentLevel_AgentLevelOne))
	if err != nil {
		logx.WithContext(l.ctx).Errorf("failed to get agent level ones: %v", err)
		return nil, err
	}
	if agentLevelOnes == nil {
		logx.WithContext(l.ctx).Errorf("failed to get agent level ones: agentLevelOnes is nil")
		return nil, nil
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
		if v, ok := agentLevelOnes[user.AgentId]; ok && v != nil {
			(*userItemsMap)[user.UserId].FirstAgentId = agentLevelOnes[user.AgentId].Id
			(*userItemsMap)[user.UserId].FirstAgentAccount = agentLevelOnes[user.AgentId].Account
		}
		(*userItemsMap)[user.UserId].AgentAccount = agentsMap[user.AgentId].Account
		(*userItemsMap)[user.UserId].CompanyAccount = companyDetail.User.Account
		(*userItemsMap)[user.UserId].CompanyName = companyDetail.User.NickName

	}
	return companyDetail.User, nil
}

func (l *logic) getUplineAgent(userList []*users.User, agentLevel int32) (map[int64]*users.User, error) {
	if len(userList) == 0 || userList == nil {
		return nil, errors.New("userList is nil")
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
		return targetLevelAgentMap, nil
	}
	uplineAgentResp, err := l.svcCtx.RpcCli.UserRpcClient().ListUser(l.ctx, &users.ListUserRequest{UserId: targetLevelAgentIds})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("failed to list users: %v", err)
		return nil, err
	}
	if uplineAgentResp == nil || uplineAgentResp.BaseResp == nil || uplineAgentResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("failed to list users: %v", uplineAgentResp.BaseResp.Message)
		return nil, err
	}
	if uplineAgentResp.UserList == nil {
		return nil, errors.New("userResp.UserList is nil")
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

// updateJobStatus 更新工单状态
func (l *logic) updateJobStatus(jobID int64, status userGroup.TransferJobStatus, remark string) {
	res, err := l.svcCtx.RpcCli.BankTypeRpcClient().UpdateTransferJobStatus(l.ctx, &userGroup.UpdateTransferJobStatusRequest{
		JobId:  jobID,
		Status: status,
		Remark: remark,
	})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("failed to update job status: %v", err)
	} else if res.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("failed to update job status: %v", res.BaseResp.Message)
	}
}

func (l *logic) filterUsersAccountAndCashflow(defaultCurrency string, filter *userGroup.TransferFilter, userItemsMap *map[int64]*userGroup.TransferUserItem) error {
	if filter == nil {
		logx.WithContext(l.ctx).Errorf("failed to filter users account and cashflow: filter is nil")
		return errors.New("filter is nil")
	}
	if userItemsMap == nil || len(*userItemsMap) == 0 {
		logx.WithContext(l.ctx).Errorf("failed to filter users account and cashflow: userItemsMap is nil")
		return nil
	}
	depositParam := lo.MapToSlice(*userItemsMap, func(id int64, item *userGroup.TransferUserItem) *cashFlow.SumAmountForDepositParam {
		result := &cashFlow.SumAmountForDepositParam{
			Currency: defaultCurrency,
			UserId:   item.UserId,
		}
		if filter.DepositStartTime != nil {
			result.CreateTimeStart = *filter.DepositStartTime
		}
		if filter.DepositEndTime != nil {
			result.CreateTimeEnd = *filter.DepositEndTime
		}
		return result
	})

	depositResp, err := l.svcCtx.RpcCli.CashFlowRpcClient().SumAmountForDeposit(l.ctx, &cashFlow.SumAmountForDepositRequest{List: depositParam})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("failed to sum amount for deposit: %v", err)
		return err
	}
	if depositResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("failed to sum amount for deposit: %v", depositResp.BaseResp.Message)
		return err
	}
	for _, item := range depositResp.List {
		if item == nil || item.Param == nil {
			continue
		}
		if (*userItemsMap)[item.Param.UserId] == nil {
			continue
		}
		(*userItemsMap)[item.Param.UserId].DepositAmount = item.Sum
		if filter.TotalDepositLt != nil && filter.TotalDepositGt != nil {
			isGt, err := base.CompareStringNumbers(*filter.TotalDepositGt, item.Sum)
			if err != nil {
				logx.WithContext(l.ctx).Errorf("failed to compare string numbers: %v", err)
				return err
			}
			isLt, err := base.CompareStringNumbers(*filter.TotalDepositLt, item.Sum)
			if err != nil {
				logx.WithContext(l.ctx).Errorf("failed to compare string numbers: %v", err)
				return err
			}
			if isGt >= 0 || isLt <= 0 {
				delete((*userItemsMap), item.Param.UserId)
			}
		}
	}

	withdrawalParam := lo.MapToSlice(*userItemsMap, func(id int64, item *userGroup.TransferUserItem) *cashFlow.SumAmountForWithdrawParam {
		return &cashFlow.SumAmountForWithdrawParam{
			Currency: defaultCurrency,
			UserId:   item.UserId,
		}
	})
	withdrawalResp, err := l.svcCtx.RpcCli.CashFlowRpcClient().SumAmountForWithdraw(l.ctx, &cashFlow.SumAmountForWithdrawRequest{List: withdrawalParam})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("failed to sum amount for withdrawal: %v", err)
		return err
	}
	if withdrawalResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("failed to sum amount for withdrawal: %v", depositResp.BaseResp.Message)
		return err
	}
	for _, item := range withdrawalResp.List {
		if item == nil || item.Param == nil {
			continue
		}
		if (*userItemsMap)[item.Param.UserId] == nil {
			continue
		}
		(*userItemsMap)[item.Param.UserId].WithdrawAmount = item.Sum
	}

	res, err := l.svcCtx.RpcCli.FinanceRpcClient().BatchListUserCreditWallet(l.ctx, &finance.BatchListUserCreditWalletRequest{Currency: defaultCurrency, UserIdList: lo.MapToSlice(*userItemsMap, func(id int64, item *userGroup.TransferUserItem) int64 {
		return item.UserId
	})})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("failed to list user credit wallet: %v", err)
		return err
	}
	if res.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("failed to list user credit wallet: %v", res.BaseResp.Message)
		return err
	}
	for _, item := range res.WalletList {
		if item == nil {
			continue
		}
		if item.Currency == defaultCurrency {
			(*userItemsMap)[item.UserId].Balance = item.Amount
		}
	}
	for key, item := range *userItemsMap {
		if item == nil {
			delete((*userItemsMap), key)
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
	return nil
}
