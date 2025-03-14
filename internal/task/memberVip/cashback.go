package memberVip

import (
	"encoding/json"
	"git.168tzi.com/cash/common/mq/mqMsg"
	"git.168tzi.com/cash/common/plugin/mq/broker"
	"git.168tzi.com/cash/common/protocol/cashFlow"
	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"github.com/pkg/errors"
	"github.com/shopspring/decimal"
	"github.com/zeromicro/go-zero/core/logx"
	"slices"
)

func (l *vipLogic) CashbackDistribution() {

	// 1. 获取全平台公司列表
	companies, err := l.svcCtx.RpcCli.UserRpcClient().GetCompanyList(l.ctx, &users.GetCompanyListRequest{})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("GetCompanyList failed: %v", err)
		return
	}

	if companies.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Infof("GetCompanyList failed: %v", companies.BaseResp.Message)
		return
	}

	for _, company := range companies.ElementList {
		// 2. 按公司分批获取未派发的返现记录
		cashbackList, err := l.listCashbackRecord(company.Company)
		if err != nil || len(cashbackList) == 0 {
			continue
		}

		// 3. 获取公司汇率
		rates, err := l.listRate(company)
		if err != nil {
			continue
		}

		// 4. 转化为用户最近充值的币种
		// 批量获取用户最近充值的币种
		userIds := make([]int64, 0, len(cashbackList))
		for _, cashback := range cashbackList {
			userIds = append(userIds, cashback.UserId)
		}

		logx.WithContext(l.ctx).Infof("listCashbackRecord cashbackList‘userIds: %v", userIds)

		currencies, err := l.getUserLastDepositCurrency(userIds)
		if err != nil {
			continue
		}

		// 5. 派发返现
		for _, cashback := range cashbackList {
			userCurrency := currencies[cashback.UserId]
			if !slices.Contains(company.Company.User.OpenCurrency, userCurrency) { // 用户最近充值币种不在公司开放币种范围内, 需转成公司默认币种
				userCurrency = company.Company.User.DefaultCurrency
			}
			l.cashbackDistribution(cashback, rates, userCurrency)
		}
	}
}

// 派发返现
func (l *vipLogic) cashbackDistribution(cashback *userGroup.CashbackRecord, rates map[string]string, currency string) error {
	rollback := true
	defer func() {
		if !rollback {
			return
		}
		// 回滚返现记录状态
		rollbackReq := userGroup.UpdateCashbackRecordRequest{
			Id:      []int64{cashback.Id},
			Claimed: new(bool),
		}
		rollbackResp, err := l.svcCtx.RpcCli.MemberVipRpcClient().UpdateCashbackRecord(l.ctx, &rollbackReq)
		if err != nil {
			logx.WithContext(l.ctx).Errorf("UpdateCashbackRecord failed: %v", err)
			return
		}
		if rollbackResp.BaseResp.Code != svcErr.Success {
			logx.WithContext(l.ctx).Infof("UpdateCashbackRecord failed: %v", rollbackResp.BaseResp.Message)
			return
		}
	}()
	// 更新返现记录状态
	updateReq := userGroup.UpdateCashbackRecordRequest{
		Id:      []int64{cashback.Id},
		Claimed: new(bool),
	}
	*updateReq.Claimed = true
	updateResp, err := l.svcCtx.RpcCli.MemberVipRpcClient().UpdateCashbackRecord(l.ctx, &updateReq)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("UpdateCashbackRecord failed: %v", err)
		return err
	}
	if updateResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Infof("UpdateCashbackRecord failed: %v", updateResp.BaseResp.Message)
		return errors.New(updateResp.BaseResp.Message)
	}

	logx.WithContext(l.ctx).Infof("cashbackDistribution update cashback: %d", cashback.Id)
	if decimal.RequireFromString(cashback.CashbackAmount).Equal(decimal.Zero) {
		rollback = false
		return nil
	}
	// 派发返现
	amount := decimal.RequireFromString(cashback.CashbackAmount).Div(decimal.RequireFromString(rates[cashback.Currency])).
		Mul(decimal.RequireFromString(rates[currency]))
	award := &mqMsg.MemberAward{
		UserId:            cashback.UserId,
		CreatorId:         cashback.CompanyId,
		OrderId:           cashback.UniqueOrderId,
		Currency:          currency,
		Amount:            amount,
		RequireAmountFlow: decimal.Zero,
		DepositType:       int32(cashFlow.DepositType_DepositTypeMemberCashbackOrder),
	}
	err = l.sendCashbackToKafka(award)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("sendCashbackToKafka failed: %v", err)
		return err
	}

	rollback = false
	return nil
}

// 获取未派发的返现记录
func (l *vipLogic) listCashbackRecord(company *users.Company) ([]*userGroup.CashbackRecord, error) {
	cashbackList, err := l.svcCtx.RpcCli.MemberVipRpcClient().ListCashbackRecord(l.ctx, &userGroup.ListCashbackRecordRequest{
		CompanyId: []int64{company.User.Id},
		Claimed:   new(bool),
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

	return cashbackList.CashbackRecords, nil
}

// 发送返现到kafka
func (l *vipLogic) sendCashbackToKafka(award *mqMsg.MemberAward) error {
	bytes, _ := json.Marshal(award)
	return l.svcCtx.Kafka.Publish(mqMsg.TopicMemberCashback, &broker.Message{Body: bytes})
}
