package memberVip

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"time"

	"git.168tzi.com/cash/common/idMaker"
	"git.168tzi.com/cash/common/mq/mqMsg"
	"git.168tzi.com/cash/common/plugin/mq/broker"
	"git.168tzi.com/cash/common/protocol/cashFlow"
	"git.168tzi.com/cash/common/protocol/system"
	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/cronjob/internal/workflows/temporal"
	"github.com/pkg/errors"
	"github.com/shopspring/decimal"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/service"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
)

const BatchSize = 1000

type CashbackDistributionParam struct {
	Timezone     string
	EndTimestamp int64
	CompanyId    int64
}

func (l *vipLogic) StartCashbackWorkflow(timezone string) error {
	id := fmt.Sprintf("%s-%s", VipCashbackDistributionWorkflowQueue, timezone)
	options := client.ScheduleOptions{
		ID: id,
		Spec: client.ScheduleSpec{
			CronExpressions: []string{l.svcCtx.Config.CronjobInterval.CashbackDistributionInterval},
			TimeZoneName:    timezone,
		},
		Action: &client.ScheduleWorkflowAction{
			TaskQueue: VipCashbackDistributionWorkflowQueue,
			Workflow:  l.CashbackDistribution,
			Args: []interface{}{
				CashbackDistributionParam{
					Timezone:     timezone,
					EndTimestamp: 0,
					CompanyId:    0,
				},
			},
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
func (l *vipLogic) CashbackDistribution(ctx workflow.Context, param CashbackDistributionParam) error {
	logger := workflow.GetLogger(ctx)
	logger.Info("MemberCashbackDistribution start")
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())

	l.now = l.nowTime(param.Timezone, workflow.Now(ctx), VipCashbackDistributionWorkflowQueue)
	if param.EndTimestamp != 0 {
		l.now = l.nowTime(param.Timezone, time.UnixMilli(param.EndTimestamp), VipCashbackDistributionWorkflowQueue)
	}

	var companyList []*users.CompanyElementInfo
	err := workflow.ExecuteActivity(ctx, l.ListCompanyActivity, context.Background()).Get(ctx, &companyList)
	if err != nil || len(companyList) == 0 {
		logger.Error("GetCompanyList failed", "error", err)
		return err
	}

	// 按公司分组 并行为每家公司启动子 Workflow
	futures := make([]workflow.ChildWorkflowFuture, len(companyList))
	for i, company := range companyList {
		if (company.Company.CompanyExtra.Timezone != param.Timezone) || (param.CompanyId != 0 && company.Company.User.Id != param.CompanyId) {
			continue
		}

		var cashbackRecordBucket []*userGroup.CashbackRecordBucket
		err := workflow.ExecuteActivity(ctx, l.GroupCashbackRecord, company.Company.User.Id).Get(ctx, &cashbackRecordBucket)
		if err != nil {
			logger.Error("GroupCashbackRecord failed", "error", err)
			return err
		}
		if len(cashbackRecordBucket) == 0 {
			continue
		}
		cctx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
			WorkflowID: fmt.Sprintf("%s-%v-%d", "cashback", l.now.UnixMilli(), company.Company.User.Id),
			TaskQueue:  SingleCompanyCashbackDistributionWorkflowQueue,
		})
		futures[i] = workflow.ExecuteChildWorkflow(cctx, l.SingleCompanyCashbackDistribution, company, cashbackRecordBucket)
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
	Amount    map[string]decimal.Decimal
	RecordIds []int64
	Timezone  string
}

// SingleCompanyCashbackDistribution workflow
func (l *vipLogic) SingleCompanyCashbackDistribution(ctx workflow.Context, company *users.CompanyElementInfo, cashbackRecordBuckets []*userGroup.CashbackRecordBucket) error {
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

	// 转化为用户最近充值的币种
	// 批量获取用户最近充值的币种
	userIds := make([]int64, 0, len(cashbackRecordBuckets))
	for _, bucket := range cashbackRecordBuckets {
		userIds = append(userIds, bucket.UserIds...)
	}
	logger.Info("listCashbackRecord cashbackList userIds", "userIds", userIds)
	var currencies map[int64]string
	endTimestamp := l.now.UnixMilli() - time.Duration(time.Hour*8).Milliseconds()
	startTimestamp := company.Company.User.CreateTime // 获取从公司创建开始到当天零点最新的用户充值记录
	if l.svcCtx.Config.Mode == service.DevMode || l.svcCtx.Config.Mode == service.TestMode {
		endTimestamp = l.now.UnixMilli()
	}
	err = workflow.ExecuteActivity(ctx, l.GetUserLastDepositCurrency, userIds, startTimestamp, endTimestamp).Get(ctx, &currencies)
	if err != nil {
		logger.Error("GetUserLastDepositCurrency failed for company", "companyId", company.Company.User.Id, "error", err)
		return err
	}

	for _, bucket := range cashbackRecordBuckets { // 分桶去处理
		cashbackToDistribute := make(map[int64]*UnionCashbackRecord, len(bucket.UserIds)) // 聚合同用户的返现记录
		if bucket.Total > BatchSize {                                                     // 当用户当日拥有的返水数量超过了桶大小，还是会装在一个桶里，但获取数据详情时会按照桶大小分批获取再聚合到UnionCashbackRecord中
			currTotal, page := 0, 1
			for currTotal < int(bucket.Total) {
				var listCashbackRecordResp userGroup.ListCashbackRecordResponse
				err = workflow.ExecuteActivity(ctx, l.ListCashbackRecord, company.Company.User.Id, bucket.UserIds, page, BatchSize).Get(ctx, &listCashbackRecordResp)
				if err != nil {
					logger.Info("listCashbackRecord failed", "error", err)
					return err
				}
				for _, cashback := range listCashbackRecordResp.CashbackRecords {
					userCurrency := currencies[cashback.UserId]
					if !slices.Contains(company.Company.User.OpenCurrency, userCurrency) { // 用户最近充值币种不在公司开放币种范围内, 需转成公司默认币种
						userCurrency = company.Company.User.DefaultCurrency
					}
					amount := decimal.RequireFromString(cashback.CashbackAmount)
					if cashbackRecord, exist := cashbackToDistribute[cashback.UserId]; exist {
						cashbackRecord.Amount[cashback.Currency] = cashbackRecord.Amount[cashback.Currency].Add(amount)
						cashbackRecord.RecordIds = append(cashbackRecord.RecordIds, cashback.Id)
					} else {
						cashbackToDistribute[cashback.UserId] = &UnionCashbackRecord{
							UserId:    cashback.UserId,
							CompanyId: cashback.CompanyId,
							AgentId:   cashback.AgentId,
							CreatorId: cashback.CompanyId,
							Currency:  userCurrency,
							Amount:    map[string]decimal.Decimal{userCurrency: amount},
							RecordIds: []int64{cashback.Id},
							Timezone:  company.Company.CompanyExtra.Timezone,
						}
					}
				}
				page++
				currTotal += BatchSize
			}
		} else {
			var listCashbackRecordResp userGroup.ListCashbackRecordResponse
			err = workflow.ExecuteActivity(ctx, l.ListCashbackRecord, company.Company.User.Id, bucket.UserIds, 1, bucket.Total).Get(ctx, &listCashbackRecordResp)
			if err != nil {
				logger.Info("listCashbackRecord failed", "error", err)
				return err
			}
			for _, cashback := range listCashbackRecordResp.CashbackRecords {
				userCurrency := currencies[cashback.UserId]
				if !slices.Contains(company.Company.User.OpenCurrency, userCurrency) { // 用户最近充值币种不在公司开放币种范围内, 需转成公司默认币种
					userCurrency = company.Company.User.DefaultCurrency
				}
				amount := decimal.RequireFromString(cashback.CashbackAmount)
				if cashbackRecord, exist := cashbackToDistribute[cashback.UserId]; exist {
					cashbackRecord.Amount[cashback.Currency] = cashbackRecord.Amount[cashback.Currency].Add(amount)
					cashbackRecord.RecordIds = append(cashbackRecord.RecordIds, cashback.Id)
				} else {
					cashbackToDistribute[cashback.UserId] = &UnionCashbackRecord{
						UserId:    cashback.UserId,
						CompanyId: cashback.CompanyId,
						AgentId:   cashback.AgentId,
						CreatorId: cashback.CompanyId,
						Currency:  userCurrency,
						Amount:    map[string]decimal.Decimal{cashback.Currency: amount},
						RecordIds: []int64{cashback.Id},
						Timezone:  company.Company.CompanyExtra.Timezone,
					}
				}
			}
		}
		// 派发返现
		for _, cashback := range cashbackToDistribute {
			var rollback bool
			err := workflow.ExecuteActivity(ctx, l.MemberCashbackDistribution, cashback, rate).Get(ctx, &rollback)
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
	}
	return nil
}

// 派发返现
func (l *vipLogic) MemberCashbackDistribution(cashback *UnionCashbackRecord, rate map[string]string) (rollback bool, err error) {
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
	totalAmount := decimal.Zero
	for currency, amount := range cashback.Amount {
		totalAmount = totalAmount.Add(amount.Div(decimal.RequireFromString(rate[currency])).Mul(decimal.RequireFromString(rate[cashback.Currency]))).Truncate(6)
	}
	if totalAmount.Equal(decimal.Zero) {
		return false, nil
	}
	companyBasicInfo, err := l.svcCtx.RpcCli.SystemRpcClient().GetCompanyBasicInfo(l.ctx, &system.GetCompanyBasicInfoRequest{
		CompanyId: cashback.CompanyId,
	})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("GetCompanyBasicInfo failed: %v", err)
		return false, err
	}
	if companyBasicInfo.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Infof("GetCompanyBasicInfo failed: %v", companyBasicInfo.BaseResp.Message)
		return false, errors.New(companyBasicInfo.BaseResp.Message)
	}

	logx.WithContext(l.ctx).Infof("GetCompanyBasicInfo companyBasicInfo: %+v", companyBasicInfo)

	timezone := cashback.Timezone
	orderPrefix := ""
	if companyBasicInfo.CompanyBasicInfo != nil {
		timezone = companyBasicInfo.CompanyBasicInfo.Timezone
		orderPrefix = companyBasicInfo.CompanyBasicInfo.OrderPrefix
	}

	// 派发返现
	merchantUniqueOrderId := idMaker.GenerateOrderIdNumberWithPrefix(orderPrefix, timezone)
	award := &mqMsg.MemberAward{
		UserId:            cashback.UserId,
		CreatorId:         cashback.CompanyId,
		Currency:          cashback.Currency,
		Amount:            totalAmount,
		OrderId:           merchantUniqueOrderId,
		RequireAmountFlow: decimal.Zero,
		CreateTime:        l.now.UnixMilli(),
		DepositType:       int32(cashFlow.DepositType_DepositTypeMemberCashbackOrder),
	}
	err = l.sendCashbackToKafka(award)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("sendCashbackToKafka failed: %v", err)
		return true, err
	}
	loc, _ := time.LoadLocation(cashback.Timezone)
	l.PromotionTransactionSync(mqMsg.PromotionType_VipCashback, cashback.CompanyId, cashback.AgentId, cashback.UserId, cashback.Currency, merchantUniqueOrderId, totalAmount, loc)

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

// 获取未派发的返现记录数量
func (l *vipLogic) GroupCashbackRecord(companyId int64) ([]*userGroup.CashbackRecordBucket, error) {
	endTimestamp := l.now.UnixMilli() - time.Duration(time.Hour*8).Milliseconds() // 生产环境只获取当天零点之前的返现纪录
	startTimestamp := endTimestamp - time.Duration(time.Hour*24).Milliseconds()   // 只获取24小时内的记录
	if l.svcCtx.Config.Mode == service.DevMode || l.svcCtx.Config.Mode == service.TestMode {
		endTimestamp = l.now.UnixMilli()
		startTimestamp = endTimestamp - time.Duration(time.Minute*10).Milliseconds() // 只获取10分钟内的记录
	}
	resp, err := l.svcCtx.RpcCli.MemberVipRpcClient().GroupUsersCashbackRecords(l.ctx, &userGroup.GroupUsersCashbackRecordsRequest{
		CompanyId:      companyId,
		Claimed:        new(bool),
		EndTimestamp:   endTimestamp,
		StartTimestamp: startTimestamp,
		BucketSize:     BatchSize,
	})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("ListCashbackRecord failed: %v", err)
		return nil, err
	}
	if resp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Infof("ListCashbackRecord failed: %v", resp.BaseResp.Message)
		return nil, errors.New(resp.BaseResp.Message)
	}
	return resp.Buckets, nil
}

// 获取未派发的返现记录
func (l *vipLogic) ListCashbackRecord(companyId int64, userIds []int64, page int64, pageSize int64) (*userGroup.ListCashbackRecordResponse, error) {
	endTimestamp := l.now.UnixMilli() - time.Duration(time.Hour*8).Milliseconds() // 生产环境只获取当天零点之前的返现纪录
	startTimestamp := endTimestamp - time.Duration(time.Hour*24).Milliseconds()   // 只获取24小时内的记录
	if l.svcCtx.Config.Mode == service.DevMode || l.svcCtx.Config.Mode == service.TestMode {
		endTimestamp = l.now.UnixMilli()
		startTimestamp = endTimestamp - time.Duration(time.Minute*10).Milliseconds() // 只获取10分钟内的记录
	}
	cashbackList, err := l.svcCtx.RpcCli.MemberVipRpcClient().ListCashbackRecord(l.ctx, &userGroup.ListCashbackRecordRequest{
		CompanyId:      []int64{companyId},
		UserId:         userIds,
		Claimed:        new(bool),
		EndTimestamp:   endTimestamp,
		StartTimestamp: startTimestamp,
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
	return cashbackList, nil
}

// 发送返现到kafka
func (l *vipLogic) sendCashbackToKafka(award *mqMsg.MemberAward) error {
	bytes, _ := json.Marshal(award)
	shardKey := strconv.FormatInt(award.UserId, 10)
	return l.svcCtx.Kafka.Publish(mqMsg.TopicMemberCashback, &broker.Message{Body: bytes, Header: map[string]string{"shardKey": shardKey}})
}
