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

	if len(companies.ElementList) == 0 {
		logx.WithContext(l.ctx).Infof("GetCompanyList no company")
		return
	}

	companyList := make([]int64, len(companies.ElementList))
	for i, company := range companies.ElementList {
		companyList[i] = company.Company.User.Id
	}

	cashbackList, err := l.listCashbackRecord(companyList)
	if err != nil || len(cashbackList) == 0 {
		logx.WithContext(l.ctx).Infof("listCashbackRecord failed: %v cashbackList %v", err, len(cashbackList))
		return
	}

	for _, company := range companies.ElementList {

		// 获取公司汇率
		rates, err := l.ListRate(company)
		if err != nil {
			continue
		}

		// 转化为用户最近充值的币种
		// 批量获取用户最近充值的币种
		cashbacks := cashbackList[company.Company.User.Id]
		if len(cashbacks) == 0 {
			logx.WithContext(l.ctx).Infof("listCashbackRecord no cashbackList for company(%v)", company.Company.User.Id)
			continue
		}
		userIds := make([]int64, 0, len(cashbacks))
		for _, cashback := range cashbacks {
			userIds = append(userIds, cashback.UserId)
		}

		logx.WithContext(l.ctx).Infof("listCashbackRecord cashbackList userIds: %v", userIds)

		currencies, err := l.GetUserLastDepositCurrency(userIds)
		if err != nil {
			continue
		}

		// 5. 派发返现
		for _, cashback := range cashbacks {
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
func (l *vipLogic) listCashbackRecord(company []int64) (map[int64][]*userGroup.CashbackRecord, error) {
	cashbackList, err := l.svcCtx.RpcCli.MemberVipRpcClient().ListCashbackRecord(l.ctx, &userGroup.ListCashbackRecordRequest{
		CompanyId: company,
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

	// 处理返回的返现记录
	res := make(map[int64][]*userGroup.CashbackRecord)
	for _, cashback := range cashbackList.CashbackRecords {
		if _, ok := res[cashback.CompanyId]; !ok {
			res[cashback.CompanyId] = make([]*userGroup.CashbackRecord, 0)
		}
		res[cashback.CompanyId] = append(res[cashback.CompanyId], cashback)
	}

	return res, nil
}

// 发送返现到kafka
func (l *vipLogic) sendCashbackToKafka(award *mqMsg.MemberAward) error {
	bytes, _ := json.Marshal(award)
	return l.svcCtx.Kafka.Publish(mqMsg.TopicMemberCashback, &broker.Message{Body: bytes})
}
