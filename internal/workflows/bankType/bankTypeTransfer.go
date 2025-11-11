package bankType

import (
	"errors"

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
	ctx = workflow.WithActivityOptions(ctx, internalTemporal.DefaultActivityOptions())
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

func (l *logic) ExcuteMemberFilterWorkflowChild(ctx workflow.Context, req *userGroup.TransferJob) error {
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

	defer func() error {
		if jobFinal {
			return nil
		}
		workflow.ExecuteActivity(ctx, l.UpdateJobStatusActivity, req.Filter.JobId, jobStatus, jobMark).Get(ctx, nil)
		if rollback {
			if err = workflow.ExecuteActivity(ctx, l.RollbackUserItemActivity, req.Filter.JobId).Get(ctx, nil); err != nil {
				logx.WithContext(l.ctx).Errorf("failed to rollback user items: %v", err)
				return err
			}
			return nil
		}
		//TODO: 删除debug日志
		logx.WithContext(l.ctx).Infof("filter job completed for job(%d) total user(%d)", req.Filter.JobId, len(userItemsMap))
		workflow.ExecuteActivity(ctx, l.UpdateJobStatusActivity, req.Filter.JobId, userGroup.TransferJobStatus_TransferJobCompleted, "filter job completed").Get(ctx, nil)
		return nil
	}()
	// 1.检查工单状态
	if err = workflow.ExecuteActivity(ctx, l.CheckTransferJobStatusActivity, req.Filter.JobId).Get(ctx, &jobFinal); err != nil {
		logx.WithContext(l.ctx).Errorf("failed to check job status: %v", err)
		return err
	}
	if jobFinal {
		logx.WithContext(l.ctx).Infof("job(%d) is completed or canceled, skip filter job", req.Filter.JobId)
		return nil
	}

	page := &users.Pagination{Page: 1, PageSize: 200}
	list := struct {
		Useritems map[int64]*userGroup.TransferUserItem
		Total     int64
	}{}
	for {
		if err = workflow.ExecuteActivity(ctx, l.FilterMemberByBaseActivity, req.Filter, page, &userItemsMap).Get(ctx, &list); err != nil {
			logx.WithContext(l.ctx).Errorf("failed to filter user list: %v", err)
			jobStatus = userGroup.TransferJobStatus_TransferJobSystemFailed
			jobMark = "failed to filter user list"
			rollback = true
			break
		}
		userItemsMap = list.Useritems
		if len(userItemsMap) == 0 {
			jobMark = "no user to transfer"
			logx.WithContext(l.ctx).Infof("no user to transfer")
			break
		}
		logx.WithContext(l.ctx).Infof("filter user list completed for job(%d) items (%v)", req.Filter.JobId, userItemsMap)
		// 2.根据risk_level筛选用户
		if err = workflow.ExecuteActivity(ctx, l.FilterUserByRiskLevelActivity, req.Filter, &userItemsMap).Get(ctx, &userItemsMap); err != nil {
			jobStatus = userGroup.TransferJobStatus_TransferJobSystemFailed
			jobMark = "failed to filter user risk level"
			rollback = true
			break
		}
		//TODO: 删除debug日志
		logx.WithContext(l.ctx).Infof("filter risk level completed for job(%d) total user(%d)", req.Filter.JobId, len(userItemsMap))

		// 3.根据bank_type筛选用户
		if err = workflow.ExecuteActivity(ctx, l.FilterMemberBankTypeActivity, req.Filter, &userItemsMap).Get(ctx, &userItemsMap); err != nil {
			jobStatus = userGroup.TransferJobStatus_TransferJobSystemFailed
			jobMark = "failed to filter user bank type"
			rollback = true
			return err
		}
		//TODO: 删除debug日志
		logx.WithContext(l.ctx).Infof("filter bank type completed for job(%d) total user(%d)", req.Filter.JobId, len(userItemsMap))

		// 6. 填充代理信息和公司信息
		companyResult := struct {
			Useritems map[int64]*userGroup.TransferUserItem
			Company   *users.User
		}{}
		if err = workflow.ExecuteActivity(ctx, l.GetAgentAndCompanyActivity, req.Filter, &userItemsMap).Get(ctx, &companyResult); err != nil {
			jobStatus = userGroup.TransferJobStatus_TransferJobSystemFailed
			jobMark = "failed to filter agent and company"
			rollback = true
			return err
		}
		userItemsMap = companyResult.Useritems
		//TODO: 删除debug日志
		logx.WithContext(l.ctx).Infof("filter agent and company completed for job(%d) total user(%d)", req.Filter.JobId, len(userItemsMap))

		// // 7. 填充用户账户和现金流信息
		// if err = workflow.ExecuteActivity(ctx, l.GetBalanceAndCashFlowActivity, companyResult.Company.DefaultCurrency, req.Filter, &userItemsMap).Get(ctx, &userItemsMap); err != nil {
		// 	jobStatus = userGroup.TransferJobStatus_TransferJobSystemFailed
		// 	jobMark = "failed to filter users account and cashflow"
		// 	rollback = true
		// 	return err
		// }
		//TODO: 删除debug日志
		logx.WithContext(l.ctx).Infof("filter users account and cashflow completed for job(%d) total user(%d)", req.Filter.JobId, len(userItemsMap))
		// 8. 创建用户项记录
		userItems := lo.MapToSlice(userItemsMap, func(id int64, item *userGroup.TransferUserItem) *userGroup.TransferUserItem {
			return item
		})
		if err = workflow.ExecuteActivity(ctx, l.BatchCreateUserItemActivity, req.Filter.JobId, &userItems).Get(ctx, nil); err != nil {
			jobStatus = userGroup.TransferJobStatus_TransferJobSystemFailed
			jobMark = "failed to create user items"
			rollback = true
			return err
		}

		// 判断是否最后一页
		start := int64((page.Page - 1) * page.PageSize)
		if start+int64(len(userItemsMap)) >= list.Total {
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
	defer func() error {
		if jobFinal {
			return nil
		}
		workflow.ExecuteActivity(ctx, l.UpdateJobStatusActivity, req.Filter.JobId, jobStatus, jobMark).Get(ctx, nil)
		if rollback {
			if err = workflow.ExecuteActivity(ctx, l.RollbackUserItemActivity, req.Filter.JobId).Get(ctx, nil); err != nil {
				logx.WithContext(l.ctx).Errorf("failed to rollback user items: %v", err)
				return err
			}
		}
		//TODO: 删除debug日志
		logx.WithContext(l.ctx).Infof("filter job completed for job(%d) total user(%d)", req.Filter.JobId, len(userItemsMap))
		if err = workflow.ExecuteActivity(ctx, l.UpdateJobStatusActivity, req.Filter.JobId, userGroup.TransferJobStatus_TransferJobCompleted, "filter job completed").Get(ctx, nil); err != nil {
			logx.WithContext(l.ctx).Errorf("failed to update job status: %v", err)
			return err
		}
		return nil
	}()
	// 1.检查工单状态
	if err = workflow.ExecuteActivity(ctx, l.CheckTransferJobStatusActivity, req.Filter.JobId).Get(ctx, &jobFinal); err != nil {
		logx.WithContext(l.ctx).Errorf("failed to check job status: %v", err)
		return err
	}
	if jobFinal {
		logx.WithContext(l.ctx).Infof("job(%d) is completed or canceled, skip filter job", req.Filter.JobId)
		return nil
	}

	if err = workflow.ExecuteActivity(ctx, l.FilterAgentByBaseActivity, req.Filter, &userItemsMap).Get(ctx, &userItemsMap); err != nil {
		logx.WithContext(l.ctx).Errorf("failed to filter user list: %v", err)
		jobStatus = userGroup.TransferJobStatus_TransferJobSystemFailed
		jobMark = "failed to filter user list"
		rollback = true
		return err
	}
	logx.WithContext(l.ctx).Infof("filter user list completed for job(%d) items (%v)", req.Filter.JobId, userItemsMap)
	if len(userItemsMap) == 0 {
		jobMark = "no user to transfer"
		logx.WithContext(l.ctx).Infof("no user to transfer")
		return nil
	}
	logx.WithContext(l.ctx).Infof("filter user list completed for job(%d) items (%v)", req.Filter.JobId, userItemsMap)
	// 2.根据risk_level筛选用户
	if err = workflow.ExecuteActivity(ctx, l.FilterUserByRiskLevelActivity, req.Filter, &userItemsMap).Get(ctx, &userItemsMap); err != nil {
		jobStatus = userGroup.TransferJobStatus_TransferJobSystemFailed
		jobMark = "failed to filter user risk level"
		rollback = true
		return err
	}
	//TODO: 删除debug日志
	logx.WithContext(l.ctx).Infof("filter risk level completed for job(%d) total user(%d)", req.Filter.JobId, len(userItemsMap))

	// 3.根据bank_type筛选用户
	if err = workflow.ExecuteActivity(ctx, l.FilterAgentBankTypeActivity, req.Filter, &userItemsMap).Get(ctx, &userItemsMap); err != nil {
		jobStatus = userGroup.TransferJobStatus_TransferJobSystemFailed
		jobMark = "failed to filter user bank type"
		rollback = true
		return err
	}
	//TODO: 删除debug日志
	logx.WithContext(l.ctx).Infof("filter bank type completed for job(%d) total user(%d)", req.Filter.JobId, len(userItemsMap))

	// 6. 填充代理信息和公司信息
	companyResult := struct {
		Useritems map[int64]*userGroup.TransferUserItem
		Company   *users.User
	}{}
	if err = workflow.ExecuteActivity(ctx, l.GetAgentAndCompanyActivity, req.Filter, &userItemsMap).Get(ctx, &companyResult); err != nil {
		jobStatus = userGroup.TransferJobStatus_TransferJobSystemFailed
		jobMark = "failed to filter agent and company"
		rollback = true
		return err
	}
	userItemsMap = companyResult.Useritems
	//TODO: 删除debug日志
	logx.WithContext(l.ctx).Infof("filter agent and company completed for job(%d) total user(%d)", req.Filter.JobId, len(userItemsMap))

	// 7. 填充用户账户和现金流信息
	// if err = workflow.ExecuteActivity(ctx, l.GetBalanceAndCashFlowActivity, companyResult.Company.DefaultCurrency, req.Filter, &userItemsMap).Get(ctx, &userItemsMap); err != nil {
	// 	jobStatus = userGroup.TransferJobStatus_TransferJobSystemFailed
	// 	jobMark = "failed to filter users account and cashflow"
	// 	rollback = true
	// 	return err
	// }
	//TODO: 删除debug日志
	logx.WithContext(l.ctx).Infof("filter users account and cashflow completed for job(%d) total user(%d)", req.Filter.JobId, len(userItemsMap))
	// 8. 创建用户项记录
	userItems := lo.MapToSlice(userItemsMap, func(id int64, item *userGroup.TransferUserItem) *userGroup.TransferUserItem {
		return item
	})
	if err = workflow.ExecuteActivity(ctx, l.BatchCreateUserItemActivity, req.Filter.JobId, &userItems).Get(ctx, nil); err != nil {
		jobStatus = userGroup.TransferJobStatus_TransferJobSystemFailed
		jobMark = "failed to create user items"
		rollback = true
		return err
	}
	return err
}
