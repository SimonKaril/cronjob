package bankType

import (
	"errors"
	"time"

	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/cronjob/internal/workflows/temporal"
	internalTemporal "git.168tzi.com/cash/cronjob/internal/workflows/temporal"
	"github.com/samber/lo"
	"github.com/zeromicro/go-zero/core/logx"
	"go.temporal.io/sdk/workflow"
)

// 银行类型调动过滤工作流
func (l *logic) ExecuteTransferFilterJobWorkflow(ctx workflow.Context, req *userGroup.TransferJob) error {
	defaultWorkflowOptions := internalTemporal.DefaultChildWorkflowOptions()
	defaultWorkflowOptions.WorkflowExecutionTimeout = 30 * time.Minute
	ctx = workflow.WithActivityOptions(ctx, internalTemporal.DefaultActivityOptions())
	ctx = workflow.WithChildOptions(ctx, defaultWorkflowOptions)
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

	var err error
	req.Filter.CompanyId = req.CompanyId
	if req.UserType == int32(users.UserType_UserTypeMember) {
		err = workflow.ExecuteChildWorkflow(ctx, l.ExcuteMemberFilterWorkflowChild, req).Get(ctx, nil)
	} else if req.UserType == int32(users.UserType_UserTypeAgent) {
		err = workflow.ExecuteChildWorkflow(ctx, l.ExcuteAgentFilterWorkflowChild, req).Get(ctx, nil)
	}
	if err != nil {
		logger.Error("ExecuteTransferFilterJobWorkflow execute filter failed", "error", err)
		return err
	}
	logger.Info("ExecuteTransferFilterJobWorkflow end")
	return nil
}

// 银行类型调度执行工作流
func (l *logic) BankTypeTransferJobWorkflow(ctx workflow.Context, req *userGroup.SaveTransferJobResultRequest) error {
	ctx = workflow.WithActivityOptions(ctx, internalTemporal.DefaultActivityOptions())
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
	executeTime := time.Now().Unix()
	if req.ExecuteTime != nil {
		executeTime = *req.ExecuteTime
	}
	resp, err := l.svcCtx.RpcCli.BankTypeRpcClient().BatchSaveMemberBankTypeTransferUserItem(l.ctx, &userGroup.BatchSaveMemberBankTypeTransferUserItemRequest{
		JobId:      req.JobId,
		UserIds:    req.UserIds,
		BankType:   req.BankType,
		ExcuteTime: executeTime,
	})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("failed to batch save member bank type transfer user item: err(%+v)", err)
		return err
	}
	if resp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("failed to batch save member bank type transfer user item: %v", resp.BaseResp.Message)
		return errors.New(resp.BaseResp.Message)
	}
	return nil
}

// 代理银行类型调动
func (l *logic) AgentBankTypeTransferExcute(req *userGroup.SaveTransferJobResultRequest) error {
	if req == nil {
		logx.WithContext(l.ctx).Errorf("failed to execute agent bank type transfer: req is nil")
		return errors.New("req is nil")
	}
	executeTime := time.Now().Unix()
	if req.ExecuteTime != nil {
		executeTime = *req.ExecuteTime
	}
	resp, err := l.svcCtx.RpcCli.BankTypeRpcClient().BatchSaveAgentBankTypeTransferUserItem(l.ctx, &userGroup.BatchSaveAgentBankTypeTransferUserItemRequest{
		JobId:      req.JobId,
		UserIds:    req.UserIds,
		BankType:   req.BankType,
		ExcuteTime: executeTime,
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

func (l *logic) ExcuteMemberFilterWorkflowChild(ctx workflow.Context, req *userGroup.TransferJob) error {
	var (
		err       error
		rollback  bool
		jobFinal  bool
		jobStatus userGroup.TransferJobStatus
		jobMark   string
	)
	rollback = false
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())
	logger := workflow.GetLogger(ctx)
	logger.Info("ExcuteMemberFilterWorkflowChild start")

	defer func() error {
		if jobFinal {
			logger.Info("ExcuteMemberFilterWorkflowChild job is final")
			return nil
		}
		workflow.ExecuteActivity(ctx, l.UpdateJobStatusActivity, req.Filter.JobId, jobStatus, jobMark).Get(ctx, nil)
		if rollback {
			if err = workflow.ExecuteActivity(ctx, l.RollbackUserItemActivity, req.Filter.JobId).Get(ctx, nil); err != nil {
				logger.Error("failed to rollback user items: ", err)
				return err
			}
			logger.Info("ExcuteMemberFilterWorkflowChild rollback")
			return nil
		}

		workflow.ExecuteActivity(ctx, l.UpdateJobStatusActivity, req.Filter.JobId, userGroup.TransferJobStatus_TransferJobCompleted, "filter job completed").Get(ctx, nil)
		logger.Info("ExcuteMemberFilterWorkflowChild end")
		return nil
	}()
	// 1.检查工单状态
	if err = workflow.ExecuteActivity(ctx, l.CheckTransferJobStatusActivity, req.Filter.JobId).Get(ctx, &jobFinal); err != nil {
		logger.Error("failed to check job status: ", err)
		return err
	}
	if jobFinal {
		logger.Info("job(", req.Filter.JobId, ") is completed or canceled, skip filter job")
		return nil
	}

	// 更新工单状态为处理中
	if err = workflow.ExecuteActivity(ctx, l.UpdateJobStatusActivity, req.Filter.JobId, userGroup.TransferJobStatus_TransferJobProcessing, jobMark).Get(ctx, nil); err != nil {
		jobStatus = userGroup.TransferJobStatus_TransferJobSystemFailed
		jobMark = "failed to update job status"
		logger.Error("failed to update job status: ", err)
		return err
	}

	page := &users.Pagination{Page: 1, PageSize: 50}
	for {
		list := struct {
			Useritems map[int64]*userGroup.TransferUserItem
			Total     int64
		}{}
		if err = workflow.ExecuteActivity(ctx, l.FilterMemberByBaseActivity, req.Filter, page, &list.Useritems).Get(ctx, &list); err != nil {
			logger.Error("failed to filter user list: ", err)
			jobStatus = userGroup.TransferJobStatus_TransferJobSystemFailed
			jobMark = "failed to filter user list"
			rollback = true
			break
		}

		if len(list.Useritems) == 0 {
			jobMark = "filter job completed"
			jobStatus = userGroup.TransferJobStatus_TransferJobCompleted
			logger.Info("no user to transfer")
			break
		}

		// 2.根据risk_level筛选用户
		var userItemsMap map[int64]*userGroup.TransferUserItem
		if err = workflow.ExecuteActivity(ctx, l.FilterMebmberByRiskLevelActivity, req.Filter, &list.Useritems).Get(ctx, &userItemsMap); err != nil {
			logger.Error("failed to filter user risk level: ", err)
			jobStatus = userGroup.TransferJobStatus_TransferJobSystemFailed
			jobMark = "failed to filter user risk level"
			rollback = true
			break
		}
		list.Useritems = userItemsMap

		// 3.根据bank_type筛选用户
		userItemsMap = make(map[int64]*userGroup.TransferUserItem)
		if err = workflow.ExecuteActivity(ctx, l.FilterMemberBankTypeActivity, req.Filter, &list.Useritems).Get(ctx, &userItemsMap); err != nil {
			logger.Error("failed to filter user bank type: ", err)
			jobStatus = userGroup.TransferJobStatus_TransferJobSystemFailed
			jobMark = "failed to filter user bank type"
			rollback = true
			return err
		}
		list.Useritems = userItemsMap

		// 6. 填充代理信息和公司信息
		companyResult := struct {
			Useritems map[int64]*userGroup.TransferUserItem
			Company   *users.User
		}{}
		if err = workflow.ExecuteActivity(ctx, l.GetAgentAndCompanyActivity, req.Filter, &list.Useritems).Get(ctx, &companyResult); err != nil {
			logger.Error("failed to filter agent and company: ", err)
			jobStatus = userGroup.TransferJobStatus_TransferJobSystemFailed
			jobMark = "failed to filter agent and company"
			rollback = true
			return err
		}
		list.Useritems = companyResult.Useritems

		// // 7. 填充用户账户和现金流信息
		userItemsMap = make(map[int64]*userGroup.TransferUserItem)
		if err = workflow.ExecuteActivity(ctx, l.GetBalanceAndCashFlowActivity, companyResult.Company.DefaultCurrency, req.Filter, &list.Useritems).Get(ctx, &userItemsMap); err != nil {
			logger.Error("failed to filter users account and cashflow: ", err)
			jobStatus = userGroup.TransferJobStatus_TransferJobSystemFailed
			jobMark = "failed to filter users account and cashflow"
			rollback = true
			return err
		}
		list.Useritems = userItemsMap
		logger.Info("banktype-transfer-filter--------- req", req, " items", list.Useritems)

		// 8. 创建用户项记录
		userItems := lo.MapToSlice(list.Useritems, func(id int64, item *userGroup.TransferUserItem) *userGroup.TransferUserItem {
			return item
		})
		if err = workflow.ExecuteActivity(ctx, l.BatchCreateUserItemActivity, req.Filter.JobId, &userItems).Get(ctx, nil); err != nil {
			logger.Error("failed to create user items: ", err)
			jobStatus = userGroup.TransferJobStatus_TransferJobSystemFailed
			jobMark = "failed to create user items"
			rollback = true
			return err
		}

		// 判断是否最后一页
		start := int64((page.Page - 1) * page.PageSize)
		if start+int64(len(list.Useritems)) >= list.Total {
			// 已经处理完最后一页
			break
		}

		page.Page++
	}

	return nil
}

func (l *logic) ExcuteAgentFilterWorkflowChild(ctx workflow.Context, req *userGroup.TransferJob) error {
	var (
		err          error
		rollback     bool
		jobFinal     bool
		jobStatus    userGroup.TransferJobStatus
		jobMark      string
		userItemsMap map[int64]*userGroup.TransferUserItem
	)
	rollback = false
	userItemsMap = make(map[int64]*userGroup.TransferUserItem)
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())
	logger := workflow.GetLogger(ctx)
	logger.Info("ExcuteAgentFilterWorkflowChild start")
	defer func() error {
		if jobFinal {
			return nil
		}
		workflow.ExecuteActivity(ctx, l.UpdateJobStatusActivity, req.Filter.JobId, jobStatus, jobMark).Get(ctx, nil)
		if rollback {
			if err = workflow.ExecuteActivity(ctx, l.RollbackUserItemActivity, req.Filter.JobId).Get(ctx, nil); err != nil {
				logger.Error("failed to rollback user items: ", err)
				return err
			}
		}

		if err = workflow.ExecuteActivity(ctx, l.UpdateJobStatusActivity, req.Filter.JobId, userGroup.TransferJobStatus_TransferJobCompleted, "filter job completed").Get(ctx, nil); err != nil {
			logger.Error("failed to update job status: ", err)
			return err
		}
		return nil
	}()
	// 1.检查工单状态
	if err = workflow.ExecuteActivity(ctx, l.CheckTransferJobStatusActivity, req.Filter.JobId).Get(ctx, &jobFinal); err != nil {
		logger.Error("failed to check job status: ", err)
		return err
	}
	if jobFinal {
		logger.Info("job(", req.Filter.JobId, ") is completed or canceled, skip filter job")
		return nil
	}
	// 更新工单状态为处理中
	if err = workflow.ExecuteActivity(ctx, l.UpdateJobStatusActivity, req.Filter.JobId, userGroup.TransferJobStatus_TransferJobProcessing, jobMark).Get(ctx, nil); err != nil {
		logger.Error("failed to update job status: ", err)
		return err
	}

	if err = workflow.ExecuteActivity(ctx, l.FilterAgentByBaseActivity, req.Filter, &userItemsMap).Get(ctx, &userItemsMap); err != nil {
		logger.Error("failed to filter user list: ", err)
		jobStatus = userGroup.TransferJobStatus_TransferJobSystemFailed
		jobMark = "failed to filter user list"
		rollback = true
		return err
	}
	if len(userItemsMap) == 0 {
		jobMark = "no user to transfer"
		logger.Info("no user to transfer")
		return nil
	}

	userItemsArray := lo.MapToSlice(userItemsMap, func(userId int64, item *userGroup.TransferUserItem) *userGroup.TransferUserItem {
		return item
	})

	var (
		start    = 0
		pageSize = 50
		total    = len(userItemsArray)
	)
	for {
		end := start + pageSize
		if end >= total {
			end = total
		}
		currentPage := userItemsArray[start:end]
		currentPageMap := lo.SliceToMap(currentPage, func(item *userGroup.TransferUserItem) (int64, *userGroup.TransferUserItem) {
			return item.UserId, item
		})
		if len(currentPageMap) == 0 {
			jobMark = "filter job completed"
			jobStatus = userGroup.TransferJobStatus_TransferJobCompleted
		}

		// 2.根据risk_level筛选用户
		var userTempItemsMap map[int64]*userGroup.TransferUserItem
		if err = workflow.ExecuteActivity(ctx, l.FilterAgentByRiskLevelActivity, req.Filter, &currentPageMap).Get(ctx, &userTempItemsMap); err != nil {
			logger.Error("failed to filter user risk level: ", err)
			jobStatus = userGroup.TransferJobStatus_TransferJobSystemFailed
			jobMark = "failed to filter user risk level"
			rollback = true
			return err
		}
		currentPageMap = userTempItemsMap

		// 3.根据bank_type筛选用户
		userTempItemsMap = make(map[int64]*userGroup.TransferUserItem)
		if err = workflow.ExecuteActivity(ctx, l.FilterAgentBankTypeActivity, req.Filter, &currentPageMap).Get(ctx, &userTempItemsMap); err != nil {
			logger.Error("failed to filter user bank type: ", err)
			jobStatus = userGroup.TransferJobStatus_TransferJobSystemFailed
			jobMark = "failed to filter user bank type"
			rollback = true
			return err
		}
		currentPageMap = userTempItemsMap

		// 6. 填充代理信息和公司信息
		companyResult := struct {
			Useritems map[int64]*userGroup.TransferUserItem
			Company   *users.User
		}{}
		if err = workflow.ExecuteActivity(ctx, l.GetAgentAndCompanyActivity, req.Filter, &currentPageMap).Get(ctx, &companyResult); err != nil {
			logger.Error("failed to filter agent and company: ", err)
			jobStatus = userGroup.TransferJobStatus_TransferJobSystemFailed
			jobMark = "failed to filter agent and company"
			rollback = true
			return err
		}
		currentPageMap = companyResult.Useritems

		// 7. 填充用户账户和现金流信息
		userTempItemsMap = make(map[int64]*userGroup.TransferUserItem)
		if err = workflow.ExecuteActivity(ctx, l.GetBalanceAndCashFlowActivity, companyResult.Company.DefaultCurrency, req.Filter, &currentPageMap).Get(ctx, &userTempItemsMap); err != nil {
			logger.Error("failed to filter users account and cashflow: ", err)
			jobStatus = userGroup.TransferJobStatus_TransferJobSystemFailed
			jobMark = "failed to filter users account and cashflow"
			rollback = true
			return err
		}
		currentPageMap = userTempItemsMap

		// 8. 创建用户项记录
		userItems := lo.MapToSlice(currentPageMap, func(id int64, item *userGroup.TransferUserItem) *userGroup.TransferUserItem {
			return item
		})
		if err = workflow.ExecuteActivity(ctx, l.BatchCreateUserItemActivity, req.Filter.JobId, &userItems).Get(ctx, nil); err != nil {
			logger.Error("failed to create user items: ", err)
			jobStatus = userGroup.TransferJobStatus_TransferJobSystemFailed
			jobMark = "failed to create user items"
			rollback = true
			return err
		}

		start += pageSize
		if end >= total {
			break
		}
	}

	logger.Info("ExcuteAgentFilterWorkflowChild end")
	return nil
}
