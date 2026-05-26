package memberVip

import (
	"context"
	"encoding/json"
	"strconv"
	"time"

	"git.168tzi.com/cash/common/mq/kafka"
	"git.168tzi.com/cash/common/mq/mqMsg"
	"git.168tzi.com/cash/common/plugin/mq/broker"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/trace"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"github.com/shopspring/decimal"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/service"
	"go.temporal.io/sdk/client"
)

// temporal workflow workflows queue
const (
	VipLevelChangeWorkflowQueue                    = "vip-level-change-workflows-queue"
	VipPromotionBonusWorkflowQueue                 = "vip-promotion-bonus-workflows-queue"
	VipCashbackDistributionWorkflowQueue           = "vip-cashback-distribution-workflows-queue"
	SingleCompanyPromotionBonusWorkflowQueue       = "single-company-promotion-bonus-workflows-queue"
	SingleCompanyCashbackDistributionWorkflowQueue = "single-company-cashback-distribution-workflows-queue"
)

type vipLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
	now    time.Time
}

func NewVipLogic(svcCtx *svc.ServiceContext) *vipLogic {
	return &vipLogic{
		ctx:    trace.NewContextWithTrace(context.Background()),
		svcCtx: svcCtx,
	}
}

func (l *vipLogic) Upsert(options client.ScheduleOptions, id string) error {
	schedule := l.svcCtx.TemporalCli.ScheduleClient().GetHandle(l.ctx, id)
	logx.WithContext(l.ctx).Infof("Update or Creating schedule: %+v\n", options)
	updateOptions := client.ScheduleUpdateOptions{
		DoUpdate: func(input client.ScheduleUpdateInput) (*client.ScheduleUpdate, error) {
			input.Description.Schedule.Spec = &options.Spec
			input.Description.Schedule.Action = options.Action
			return &client.ScheduleUpdate{
				Schedule: &input.Description.Schedule,
			}, nil
		},
	}
	if err := schedule.Update(l.ctx, updateOptions); err == nil {
		return nil
	}
	_, err := l.svcCtx.TemporalCli.ScheduleClient().Create(l.ctx, options)
	return err
}

func (l *vipLogic) nowTime(timezone string, now time.Time, workflowType string) time.Time {
	loc := time.UTC
	if timezone != "" {
		loc, _ = time.LoadLocation(timezone)
	}
	now = now.In(loc)
	var t time.Time
	switch {
	case l.svcCtx.Config.Mode == service.DevMode || l.svcCtx.Config.Mode == service.TestMode || workflowType == VipPromotionBonusWorkflowQueue:
		t = time.Date(now.Year(), now.Month(), now.Day(), now.Hour(), (now.Minute()/10)*10, 0, 0, loc)
	case workflowType == VipLevelChangeWorkflowQueue:
		t = time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, loc)
	case workflowType == VipCashbackDistributionWorkflowQueue:
		t = time.Date(now.Year(), now.Month(), now.Day(), 8, 0, 0, 0, loc)
	}
	return t
}

func (l *vipLogic) PromotionTransactionSync(promotionType mqMsg.PromotionType, companyId, agentId, userId int64, currency, transactionId string, amount decimal.Decimal, loc *time.Location) {
	msg := mqMsg.PromotionTransactionSync{
		PromotionType: int8(promotionType),
		CompanyId:     companyId,
		AgentId:       agentId,
		UserId:        userId,
		UserType:      int8(users.UserType_UserTypeMember),
		Currency:      currency,
		Amount:        amount,
		CreateTime:    l.now.In(loc).Format("2006-01-02 15:04:05"),
		TransactionID: transactionId,
	}
	shardKey := strconv.FormatInt(userId, 10)
	bytes, _ := json.Marshal(msg)
	header := map[string]string{kafka.TraceIdKey: trace.GetTraceIdFromContext(l.ctx), "shardKey": shardKey}
	go func() {
		if _, _, err := l.svcCtx.Kafka.PublishRawJson(mqMsg.TopicPromotionTransaction, &broker.Message{
			Header: header,
			Body:   bytes,
		}); err != nil {
			logx.WithContext(l.ctx).Errorf("logic.PromotionTransactionSync sends to kafka  error! msg(%+v) err(%+v)", msg, err)
		}
	}()
}
