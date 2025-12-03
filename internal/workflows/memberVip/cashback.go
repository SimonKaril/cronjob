package memberVip

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"git.168tzi.com/cash/common/idMaker"
	"git.168tzi.com/cash/common/mq/mqMsg"
	"git.168tzi.com/cash/common/plugin/mq/broker"
	"git.168tzi.com/cash/common/protocol/cashFlow"
	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/cronjob/internal/workflows/temporal"
	"github.com/google/uuid"
	"github.com/pkg/errors"
	"github.com/shopspring/decimal"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/service"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
)

func (l *vipLogic) StartCashbackWorkflow(timezone string) error {
	id := fmt.Sprintf("%s-%s", VipCashbackDistributionWorkflowQueue, timezone)
	options := client.ScheduleOptions{
		ID: id,
		Spec: client.ScheduleSpec{
			CronExpressions: []string{l.svcCtx.Config.CronjobInterval.CashbackDistributionInterval},
			TimeZoneName:    timezone,
		},
		Action: &client.ScheduleWorkflowAction{
			TaskQueue:                VipCashbackDistributionWorkflowQueue,
			Workflow:                 l.CashbackDistribution,
			Args:                     []interface{}{timezone},
			RetryPolicy:              temporal.DefaultRetryPolicy(),
			WorkflowExecutionTimeout: time.Minute * 10,
			WorkflowRunTimeout:       time.Minute * 10,
			WorkflowTaskTimeout:      time.Minute,
		},
	}
	err := l.Upsert(options, id)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("Unable to start MemberCashbackDistribution err(%+v)", err)
	}
	return err
}

// CashbackDistribution workflow
func (l *vipLogic) CashbackDistribution(ctx workflow.Context, timezone string) error {
	logger := workflow.GetLogger(ctx)
	logger.Info("MemberCashbackDistribution start")
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())

	l.now = l.nowTime(timezone, workflow.Now(ctx), VipCashbackDistributionWorkflowQueue)

	var companyList []*users.CompanyElementInfo
	err := workflow.ExecuteActivity(ctx, l.ListCompanyActivity, context.Background()).Get(ctx, &companyList)
	if err != nil || len(companyList) == 0 {
		logger.Error("GetCompanyList failed", "error", err)
		return err
	}

	// 按公司分组 并行为每家公司启动子 Workflow
	futures := make([]workflow.ChildWorkflowFuture, len(companyList))
	for i, company := range companyList {
		if company.Company.CompanyExtra.Timezone != timezone {
			continue
		}
		cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
			WorkflowID: fmt.Sprintf("%s-%v-%d", "cashback", l.now.UnixMilli(), company.Company.User.Id),
			TaskQueue:  SingleCompanyCashbackDistributionWorkflowQueue,
		})
		futures[i] = workflow.ExecuteChildWorkflow(cctx, l.SingleCompanyCashbackDistribution, company)
	}

	// 等待所有子 Workflow 完成
	for _, f := range futures {
		if f == nil {
			continue
		}
		if err := f.Get(ctx, nil); err != nil {
			logger.Error("SingleCompanyCashbackDistribution failed", "error", err)
			return err
		}
	}
	return nil
}

type UnionCashbackRecord struct {
	UserId    int64
	CompanyId int64
	AgentId   int64
	CreatorId int64
	OrderId   string
	Currency  string
	Amount    decimal.Decimal
	RecordIds []int64
	Timezone  string
}

// SingleCompanyCashbackDistribution workflow
func (l *vipLogic) SingleCompanyCashbackDistribution(ctx workflow.Context, company *users.CompanyElementInfo) error {
	logger := workflow.GetLogger(ctx)
	logger.Info("SingleCompanyCashbackDistribution start")
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())

	// 获取公司汇率
	var rate map[string]string
	err := workflow.ExecuteActivity(ctx, l.ListRate, company).Get(ctx, &rate)
	if err != nil {
		logger.Error("ListRate failed for company", "companyId", company.Company.User.Id, "error", err)
		return err
	}

	var (
		listCashbackRecordResp *userGroup.ListCashbackRecordResponse
		page, pageSize         = 1, 500
	)
	err = workflow.ExecuteActivity(ctx, l.ListCashbackRecord, []int64{company.Company.User.Id}, page, pageSize).Get(ctx, &listCashbackRecordResp)
	if err != nil {
		logger.Info("listCashbackRecord failed", "error", err)
		return err
	}
	cashbacks := make([]*userGroup.CashbackRecord, 0, listCashbackRecordResp.Pagination.Total)
	cashbacks = append(cashbacks, listCashbackRecordResp.CashbackRecords...)
	currTotals := pageSize
	total := int(listCashbackRecordResp.Pagination.Total)
	for currTotals < total {
		page++
		err = workflow.ExecuteActivity(ctx, l.ListCashbackRecord, []int64{company.Company.User.Id}, page, pageSize).Get(ctx, &listCashbackRecordResp)
		if err != nil {
			logger.Info("listCashbackRecord failed", "error", err)
			return err
		}
		cashbacks = append(cashbacks, listCashbackRecordResp.CashbackRecords...)
		currTotals += pageSize
	}
	if len(cashbacks) == 0 {
		return nil
	}

	// 转化为用户最近充值的币种
	// 批量获取用户最近充值的币种
	userIds := make([]int64, 0, len(cashbacks))
	for _, cashback := range cashbacks {
		userIds = append(userIds, cashback.UserId)
	}

	logger.Info("listCashbackRecord cashbackList userIds", "userIds", userIds)

	var currencies map[int64]string
	err = workflow.ExecuteActivity(ctx, l.GetUserLastDepositCurrency, userIds).Get(ctx, &currencies)
	if err != nil {
		logger.Error("GetUserLastDepositCurrency failed for company", "companyId", company.Company.User.Id, "error", err)
		return err
	}

	// 聚合同用户的返现记录
	cashbackToDistribute := make(map[int64]*UnionCashbackRecord, len(cashbacks))
	for _, cashback := range cashbacks {
		userCurrency := currencies[cashback.UserId]
		if !slices.Contains(company.Company.User.OpenCurrency, userCurrency) { // 用户最近充值币种不在公司开放币种范围内, 需转成公司默认币种
			userCurrency = company.Company.User.DefaultCurrency
		}
		amount := decimal.RequireFromString(cashback.CashbackAmount).Div(decimal.RequireFromString(rate[cashback.Currency])).
			Mul(decimal.RequireFromString(rate[userCurrency]))
		if cashbackRecord, exist := cashbackToDistribute[cashback.UserId]; exist {
			cashbackRecord.Amount = cashbackRecord.Amount.Add(amount)
			cashbackRecord.RecordIds = append(cashbackRecord.RecordIds, cashback.Id)
		} else {
			cashbackToDistribute[cashback.UserId] = &UnionCashbackRecord{
				UserId:    cashback.UserId,
				CompanyId: cashback.CompanyId,
				AgentId:   cashback.AgentId,
				CreatorId: cashback.CompanyId,
				Currency:  userCurrency,
				Amount:    amount,
				RecordIds: []int64{cashback.Id},
				Timezone:  company.Company.CompanyExtra.Timezone,
			}
		}
	}

	// 派发返现
	for _, cashback := range cashbackToDistribute {
		var rollback bool
		err := workflow.ExecuteActivity(ctx, l.MemberCashbackDistribution, cashback).Get(ctx, &rollback)
		if err != nil && !rollback {
			logger.Error("MemberCashbackDistribution failed for company", "companyId", company.Company.User.Id, "error", err)
			return err
		}
		if rollback {
			err = workflow.ExecuteActivity(ctx, l.CashbackRollback, cashback.RecordIds, err.Error()).Get(ctx, nil)
			if err != nil {
				logger.Error("CashbackRollback failed for company", "companyId", company.Company.User.Id, "error", err)
				return err
			}
		}
	}
	return nil
}

// 派发返现
func (l *vipLogic) MemberCashbackDistribution(cashback *UnionCashbackRecord) (rollback bool, err error) {
	// 更新返现记录状态
	updateReq := userGroup.UpdateCashbackRecordRequest{
		Id:             cashback.RecordIds,
		DispatchStatus: 1,
		DispatchTime:   l.now.UnixMilli(),
	}
	updateResp, err := l.svcCtx.RpcCli.MemberVipRpcClient().UpdateCashbackRecord(l.ctx, &updateReq)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("UpdateCashbackRecord failed: %v", err)
		return false, err
	}
	if updateResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Infof("UpdateCashbackRecord failed: %v", updateResp.BaseResp.Message)
		return false, errors.New(updateResp.BaseResp.Message)
	}

	logx.WithContext(l.ctx).Infof("MemberCashbackDistribution update cashback: %+v", cashback)
	if cashback.Amount.Equal(decimal.Zero) {
		return false, nil
	}
	// 派发返现
	merchantUniqueOrderId := idMaker.GenerateOrderId(cashback.CompanyId, idMaker.MemberRebate, uuid.NewString())
	award := &mqMsg.MemberAward{
		UserId:            cashback.UserId,
		CreatorId:         cashback.CompanyId,
		Currency:          cashback.Currency,
		Amount:            cashback.Amount,
		OrderId:           merchantUniqueOrderId,
		RequireAmountFlow: decimal.Zero,
		DepositType:       int32(cashFlow.DepositType_DepositTypeMemberCashbackOrder),
	}
	err = l.sendCashbackToKafka(award)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("sendCashbackToKafka failed: %v", err)
		return true, err
	}
	loc, _ := time.LoadLocation(cashback.Timezone)
	l.PromotionTransactionSync(mqMsg.PromotionType_VipCashback, cashback.CompanyId, cashback.AgentId, cashback.UserId, cashback.Currency, merchantUniqueOrderId, cashback.Amount, loc)

	return false, nil
}

func (l *vipLogic) CashbackRollback(ids []int64, failReason string) error {
	// 回滚返现记录状态
	rollbackReq := userGroup.UpdateCashbackRecordRequest{
		Id:             ids,
		DispatchStatus: 1,
		FailReason:     failReason,
	}
	rollbackResp, err := l.svcCtx.RpcCli.MemberVipRpcClient().UpdateCashbackRecord(l.ctx, &rollbackReq)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("UpdateCashbackRecord failed: %v", err)
		return err
	}
	if rollbackResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Infof("UpdateCashbackRecord failed: %v", rollbackResp.BaseResp.Message)
		return errors.New(rollbackResp.BaseResp.Message)
	}
	return nil
}

// 获取未派发的返现记录
func (l *vipLogic) ListCashbackRecord(company []int64, page int64, pageSize int64) (*userGroup.ListCashbackRecordResponse, error) {
	endTimestamp := l.now.UnixMilli() - time.Duration(time.Hour*8).Milliseconds() // 生产环境只获取当天零点之前的返现纪录
	if l.svcCtx.Config.Mode == service.DevMode || l.svcCtx.Config.Mode == service.TestMode {
		endTimestamp = 0
	}
	cashbackList, err := l.svcCtx.RpcCli.MemberVipRpcClient().ListCashbackRecord(l.ctx, &userGroup.ListCashbackRecordRequest{
		CompanyId:    company,
		Claimed:      new(bool),
		EndTimestamp: endTimestamp,
		Pagination: &userGroup.Pagination{
			Page:     page,
			PageSize: pageSize,
		},
	})

	if err != nil {
		logx.WithContext(l.ctx).Errorf("ListCashbackRecord failed: %v", err)
		return nil, err
	}

	if cashbackList.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Infof("ListCashbackRecord failed: %v", cashbackList.BaseResp.Message)
		return nil, errors.New(cashbackList.BaseResp.Message)
	}

	if len(cashbackList.CashbackRecords) == 0 {
		return nil, nil
	}
	return cashbackList, nil

	// 处理返回的返现记录
	// res := make(map[int64][]*userGroup.CashbackRecord)
	// for _, cashback := range cashbackList.CashbackRecords {
	// 	if _, ok := res[cashback.CompanyId]; !ok {
	// 		res[cashback.CompanyId] = make([]*userGroup.CashbackRecord, 0)
	// 	}
	// 	res[cashback.CompanyId] = append(res[cashback.CompanyId], cashback)
	// }

	// return res, nil
}

// 发送返现到kafka
func (l *vipLogic) sendCashbackToKafka(award *mqMsg.MemberAward) error {
	bytes, _ := json.Marshal(award)
	return l.svcCtx.Kafka.Publish(mqMsg.TopicMemberCashback, &broker.Message{Body: bytes})
}
