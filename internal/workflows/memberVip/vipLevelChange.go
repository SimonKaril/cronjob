package memberVip

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"time"

	"git.168tzi.com/cash/cronjob/internal/workflows/temporal"

	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"github.com/zeromicro/go-zero/core/logx"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
)

const vipLevelChangeBatchSize int64 = 1000

type ProcessVipMemberBatchParam struct {
	Company         *users.Company
	VipConfig       []*userGroup.VipLevelWithConfig
	Cursor          int64
	PageSize        int64
	MinCashFlow     string
	MinTotalDeposit string
}

type FetchVipMemberBatchParam struct {
	CompanyId       int64
	Cursor          int64
	PageSize        int64
	MinCashFlow     string
	MinTotalDeposit string
}

type FetchVipMemberBatchResp struct {
	Members     []*userGroup.VipMemberWithLevelAndConfig
	Count       int64
	FirstUserID int64
	LastUserID  int64
	NextCursor  int64
}

type ProcessVipMemberBatchResult struct {
	Count       int64
	FirstUserID int64
	LastUserID  int64
	NextCursor  int64
}

type VipLevelChangeParam struct {
	Timezone  string
	CompanyId int64
}

func (l *vipLogic) StartVipLevelChangeWorkflow(timezone string) error {
	id := fmt.Sprintf("%s-%s", VipLevelChangeWorkflowQueue, timezone)
	options := client.ScheduleOptions{
		ID: id,
		Spec: client.ScheduleSpec{
			CronExpressions: []string{l.svcCtx.Config.CronjobInterval.VipLevelChangeInterval},
			TimeZoneName:    timezone,
		},
		Action: &client.ScheduleWorkflowAction{
			TaskQueue: VipLevelChangeWorkflowQueue,
			Workflow:  l.VipLevelChange,
			Args: []interface{}{
				VipLevelChangeParam{
					Timezone:  timezone,
					CompanyId: 0,
				},
			},
			RetryPolicy:              temporal.DefaultRetryPolicy(),
			WorkflowExecutionTimeout: time.Minute * 30,
			WorkflowRunTimeout:       time.Minute * 20,
			WorkflowTaskTimeout:      time.Minute,
		},
	}
	err := l.Upsert(options, id)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("Unable to start VipLevelChangeWorkflow err(%+v)", err)
	}
	return err
}

func (l *vipLogic) VipLevelChange(ctx workflow.Context, param VipLevelChangeParam) error {
	logger := workflow.GetLogger(ctx)
	logger.Info("VipLevelChange start", "timezone", param.Timezone)
	defer logger.Info("VipLevelChange end", "timezone", param.Timezone)
	l.now = l.nowTime(param.Timezone, workflow.Now(ctx), VipLevelChangeWorkflowQueue)
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())
	ctx = workflow.WithChildOptions(ctx, temporal.DefaultChildWorkflowOptions())
	var companyList []*users.CompanyElementInfo
	err := workflow.ExecuteActivity(ctx, l.ListCompanyActivity).Get(ctx, &companyList)
	if err != nil {
		logger.Error("GetCompanyList error", "error", err)
		return err
	}
	// 遍历公司
	currCmpList, companyIds := make([]*users.CompanyElementInfo, 0), make([]int64, 0)
	for _, company := range companyList {
		if (company.Company.CompanyExtra.Timezone != param.Timezone) || (param.CompanyId != 0 && company.Company.User.Id != param.CompanyId) {
			continue
		}
		if company.Company.CompanyExtra.Timezone == param.Timezone {
			currCmpList = append(currCmpList, company)
			companyIds = append(companyIds, company.Company.User.Id)
		}
	}
	var listVipConfigResponse *userGroup.ListVipConfigResponse
	err = workflow.ExecuteActivity(ctx, l.ListVipConfigActivity, companyIds).Get(ctx, &listVipConfigResponse)
	if err != nil {
		logger.Error("ListVipConfig error", "request", companyIds, "error", err)
		return err
	}
	futures := make([]workflow.ChildWorkflowFuture, len(currCmpList))
	for index, company := range currCmpList {
		vipLevelWithConfigs, ok := listVipConfigResponse.VipLevelWithConfigs[company.Company.User.Id]
		if !ok || len(vipLevelWithConfigs.VipLevelWithConfigs) == 0 {
			continue
		}
		cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
			WorkflowID: fmt.Sprintf("%s-%v-%d", "viplevelchange", l.now.UnixMilli(), company.Company.User.Id),
		})
		futures[index] = workflow.ExecuteChildWorkflow(cctx, l.SingleCompanyVipLevelChange, company.Company, vipLevelWithConfigs.VipLevelWithConfigs)
	}
	for _, f := range futures {
		if f == nil {
			continue
		}
		if err := f.Get(ctx, nil); err != nil {
			logger.Error("SingleCompanyVipLevelChange error", "error", err)
			continue
		}
	}

	return nil
}

type LevelRetentionResp struct {
	Retent      bool
	ChangeIsVip bool
	VipMember   *userGroup.VipMember
}

type LevelPromotionResp struct {
	Promoted    bool
	ChangeIsVip bool
	VipMember   *userGroup.VipMember
}

// SingleCompanyVipLevelChange 单公司 VIP 等级变更协调器：
// 按游标分页派发 ProcessVipMemberBatch 子工作流，根据子工作流返回的小结果推进游标。
func (l *vipLogic) SingleCompanyVipLevelChange(ctx workflow.Context, company *users.Company, vipConfig []*userGroup.VipLevelWithConfig) error {
	ctx = workflow.WithChildOptions(ctx, temporal.DefaultChildWorkflowOptions())
	logger := workflow.GetLogger(ctx)
	logger.Info("processCompanyVipLevelChange", "company", company.User.Account)

	parentWorkflowID := workflow.GetInfo(ctx).WorkflowExecution.ID
	cursor := int64(0)
	pageNo := int64(1)

	// 按 Level 数字升序，确保 vipConfig[0] 为最低等级
	sort.Slice(vipConfig, func(i, j int) bool {
		return vipConfig[i].VipLevel.Level < vipConfig[j].VipLevel.Level
	})
	// 拿最低等级的流水门槛作为服务端过滤条件，低于此流水的会员永远不会晋级，无需拉取
	minCashFlow := "0"
	minTotalDeposit := "0"
	if len(vipConfig) > 0 && vipConfig[0].VipLevelConfig != nil {
		minCashFlow = vipConfig[0].VipLevelConfig.CashFlowRequired
		minTotalDeposit = vipConfig[0].VipLevelConfig.TotalDeposit
	}

	for {
		childID := fmt.Sprintf("%s-page-%06d-cursor-%d", parentWorkflowID, pageNo, cursor)

		childOptions := temporal.DefaultChildWorkflowOptions()
		childOptions.WorkflowID = childID
		cctx := workflow.WithChildOptions(ctx, childOptions)
		f := workflow.ExecuteChildWorkflow(cctx, l.ProcessVipMemberBatch, ProcessVipMemberBatchParam{
			Company:         company,
			VipConfig:       vipConfig,
			Cursor:          cursor,
			PageSize:        vipLevelChangeBatchSize,
			MinCashFlow:     minCashFlow,
			MinTotalDeposit: minTotalDeposit,
		})

		var result ProcessVipMemberBatchResult
		if err := f.Get(ctx, &result); err != nil {
			logger.Error("ProcessVipMemberBatch error", "childID", childID, "cursor", cursor, "error", err)
			return err
		}

		if result.Count == 0 {
			break
		}

		logger.Info("ProcessVipMemberBatch result",
			"childID", childID,
			"count", result.Count,
			"firstUserID", result.FirstUserID,
			"lastUserID", result.LastUserID,
		)

		// 防止服务端游标语义错误（>= 而非 >）导致死循环
		if result.NextCursor <= cursor {
			return fmt.Errorf("vip level change cursor not advanced: cursor=%d nextCursor=%d", cursor, result.NextCursor)
		}
		// 不足一批 ⇒ 已经是最后一批
		if result.Count < vipLevelChangeBatchSize {
			break
		}
		cursor = result.NextCursor
		pageNo++
	}

	return nil
}

// ProcessVipMemberBatch 子工作流：通过 Activity 拉取一批会员，并对该批会员执行保级 / 晋级逻辑。
// 返回小结果用于父工作流推进游标。
func (l *vipLogic) ProcessVipMemberBatch(ctx workflow.Context, param ProcessVipMemberBatchParam) (*ProcessVipMemberBatchResult, error) {
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())
	logger := workflow.GetLogger(ctx)

	var batchResp FetchVipMemberBatchResp
	if err := workflow.ExecuteActivity(ctx, l.FetchVipMemberBatchActivity, FetchVipMemberBatchParam{
		CompanyId:       param.Company.User.Id,
		Cursor:          param.Cursor,
		PageSize:        param.PageSize,
		MinCashFlow:     param.MinCashFlow,
		MinTotalDeposit: param.MinTotalDeposit,
	}).Get(ctx, &batchResp); err != nil {
		logger.Error("FetchVipMemberBatchActivity error", "company", param.Company.User.Account, "cursor", param.Cursor, "error", err)
		return nil, err
	}

	logger.Info("ProcessVipMemberBatch start",
		"company", param.Company.User.Account,
		"cursor", param.Cursor,
		"size", batchResp.Count,
		"firstUserID", batchResp.FirstUserID,
		"lastUserID", batchResp.LastUserID,
	)
	defer logger.Info("ProcessVipMemberBatch end", "company", param.Company.User.Account)

	for _, member := range batchResp.Members {
		if member.VipMember.DowngradeAt == 0 {
			member.VipMember.DowngradeAt = param.Company.User.CreateTime
		}
		if member.VipMember.CurrentLevelId != 0 {
			// 检查保级规则
			var levelRetentionResp LevelRetentionResp
			if err := workflow.ExecuteActivity(ctx, l.LevelRetentionActivity, param.VipConfig, member).Get(ctx, &levelRetentionResp); err != nil {
				continue
			}
			// 记录更新后的数据
			if levelRetentionResp.VipMember != nil {
				var savedVipMember *userGroup.VipMember
				if err := workflow.ExecuteActivity(ctx, l.SaveVipMemberActivity, levelRetentionResp.VipMember).Get(ctx, &savedVipMember); err != nil {
					continue
				}
				member.VipMember = levelRetentionResp.VipMember
			}
			// 如果用户降级为普通会员，需更改用户状态
			if levelRetentionResp.ChangeIsVip {
				if err := workflow.ExecuteActivity(ctx, l.ChangeIsVipActivity, member.VipMember.UserId, false).Get(ctx, nil); err != nil {
					continue
				}
			}
			// 如果用户保级失败则无需判断晋级规则直接进入下一个循环
			if !levelRetentionResp.Retent {
				continue
			}
		}
		for i := int(member.CurrentLevel.Level); i < len(param.VipConfig); i++ {
			nextLevel := param.VipConfig[i]
			// 检查晋级规则， 晋级规则不通过直接返回
			levelPromotionResp, err := l.LevelPromotionActivity(logger, nextLevel, member)
			if err != nil || !levelPromotionResp.Promoted {
				break
			}
			// 晋级规则通过后创建晋级彩金记录
			var createVipRewardResp userGroup.CreateVipRewardResponse
			if err := workflow.ExecuteActivity(ctx, l.CreateVipRewardActivity, nextLevel, member).Get(ctx, &createVipRewardResp); err != nil {
				break
			}
			// 如果用户从普通用户晋级，需更改用户状态
			if levelPromotionResp.ChangeIsVip {
				var user *users.User
				if err := workflow.ExecuteActivity(ctx, l.ChangeIsVipActivity, member.VipMember.UserId, true).Get(ctx, &user); err != nil {
					break
				}
				levelPromotionResp.VipMember.UserId = user.Id
				levelPromotionResp.VipMember.AgentId = user.AgentId
				levelPromotionResp.VipMember.AccountName = user.Account
			}
			if createVipRewardResp.BaseResp.Code != svcErr.SvcErrorExistRecord {
				levelPromotionResp.VipMember.HighestVipType = nextLevel.VipLevel.VipType
			}
			var savedVipMember *userGroup.VipMember
			if err := workflow.ExecuteActivity(ctx, l.SaveVipMemberActivity, levelPromotionResp.VipMember).Get(ctx, &savedVipMember); err != nil {
				break
			}
			member.VipMember = savedVipMember
		}
	}

	return &ProcessVipMemberBatchResult{
		Count:       batchResp.Count,
		FirstUserID: batchResp.FirstUserID,
		LastUserID:  batchResp.LastUserID,
		NextCursor:  batchResp.NextCursor,
	}, nil
}

// 单次调用最多返回 PageSize 条会员（按 user_id 升序），并把最后一条 user_id 作为 NextCursor 返回。
func (l *vipLogic) FetchVipMemberBatchActivity(ctx context.Context, param FetchVipMemberBatchParam) (*FetchVipMemberBatchResp, error) {
	logx.WithContext(l.ctx).Infof("FetchVipMemberBatchActivity start company(%d) cursor(%d) pageSize(%d)", param.CompanyId, param.Cursor, param.PageSize)
	defer logx.WithContext(l.ctx).Infof("FetchVipMemberBatchActivity end company(%d) cursor(%d)", param.CompanyId, param.Cursor)

	req := &userGroup.StreamVipMemberByCursorRequest{
		CompanyId:        param.CompanyId,
		UserId:           param.Cursor,
		PageSize:         param.PageSize,
		IncludeZero:      true,
		CashFlowRequired: param.MinCashFlow,
	}
	stream, err := l.svcCtx.RpcCli.MemberVipRpcClient().StreamVipMemberByCursor(ctx, req)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("StreamVipMemberByCursor rpc error req(%+v) err(%v)", req, err)
		return nil, err
	}

	batch := make([]*userGroup.VipMemberWithLevelAndConfig, 0, int(param.PageSize))
	for int64(len(batch)) < param.PageSize {
		resp, recvErr := stream.Recv()
		if recvErr != nil {
			if recvErr == io.EOF {
				break
			}
			logx.WithContext(l.ctx).Errorf("StreamVipMemberByCursor recv error req(%+v) err(%v)", req, recvErr)
			return nil, recvErr
		}
		if resp.BaseResp.Code != svcErr.Success {
			logx.WithContext(l.ctx).Errorf("StreamVipMemberByCursor rpc error resp(%+v)", resp.BaseResp)
			return nil, errors.New(resp.BaseResp.Message)
		}
		batch = append(batch, resp.VipMembers...)
	}

	result := &FetchVipMemberBatchResp{
		Members: batch,
		Count:   int64(len(batch)),
	}
	if len(batch) > 0 {
		result.FirstUserID = batch[0].VipMember.UserId
		result.LastUserID = batch[len(batch)-1].VipMember.UserId
		result.NextCursor = result.LastUserID
	}
	return result, nil
}
