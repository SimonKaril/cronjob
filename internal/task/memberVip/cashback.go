package memberVip

import (
	"git.168tzi.com/cash/common/protocol/currency"
	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"github.com/pkg/errors"
	"github.com/shopspring/decimal"
	"github.com/zeromicro/go-zero/core/logx"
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
		cashbackList, err := l.listCashbackRecord(company)
		if err != nil || len(cashbackList) == 0 {
			continue
		}

		// 3. 按用户归类不同币种及返现记录
		cashbackMap := make(map[int64]map[string]decimal.Decimal)
		recordMap := make(map[int64][]int64)
		for _, cashback := range cashbackList {
			if _, ok := cashbackMap[cashback.UserId]; !ok {
				cashbackMap[cashback.UserId] = make(map[string]decimal.Decimal)
			}
			cashbackMap[cashback.UserId][cashback.Currency] = decimal.RequireFromString(cashback.CashbackAmount)

			recordMap[cashback.UserId] = append(recordMap[cashback.UserId], cashback.Id)
		}

		// 4. 获取公司汇率
		rates, err := l.listRate(company)
		if err != nil {
			return
		}

		// 5. 合并为用户最近投注的币种
		userAmount := make(map[int64]decimal.Decimal)
		for userId, cashback := range cashbackMap {
			amount := l.mergeToOneCurrency(cashback, rates, company.Company.User.DefaultCurrency)
			userAmount[userId] = amount
		}

		for userId, _ := range userAmount {
			l.cashbackDistribution(userId, recordMap[userId], userAmount[userId])
		}
	}
}

func (l *vipLogic) cashbackDistribution(userId int64, records []int64, amount decimal.Decimal) error {
	rollback := true
	defer func() {
		if !rollback {
			return
		}
		// 回滚返现记录状态
		rollbackReq := userGroup.UpdateCashbackRecordRequest{
			Id:      records,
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
		Id:      records,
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
	// 6. 派发返现
	// TODO: 派发返现 send to kafka
	err = l.sendCashbackToKafka(userId, amount)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("sendCashbackToKafka failed: %v", err)
		return err
	}

	rollback = false
	return nil
}

// 获取未派发的返现记录
func (l *vipLogic) listCashbackRecord(company *users.CompanyElementInfo) ([]*userGroup.CashbackRecord, error) {
	cashbackList, err := l.svcCtx.RpcCli.MemberVipRpcClient().ListCashbackRecord(l.ctx, &userGroup.ListCashbackRecordRequest{
		CompanyId: []int64{company.Company.User.Id},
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

// 获取公司汇率
func (l *vipLogic) listRate(company *users.CompanyElementInfo) (map[string]string, error) {
	rates, err := l.svcCtx.RpcCli.CurrencyRpcClient().ListManualExchangeRate(l.ctx, &currency.ListManualExchangeRateRequest{
		CompanyId:    company.Company.User.Id,
		BaseCurrency: company.Company.User.DefaultCurrency,
		Pagination: &currency.Pagination{
			Page:     1,
			PageSize: 100,
		},
	})

	if err != nil {
		logx.WithContext(l.ctx).Errorf("ListManualExchangeRate failed: %v", err)
		return nil, err
	}

	if rates.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Infof("ListManualExchangeRate failed: %v", rates.BaseResp.Message)
		return nil, errors.New(rates.BaseResp.Message)
	}

	exchangeRate := make(map[string]string)
	for _, rate := range rates.Info {
		exchangeRate[rate.TargetCurrency] = rate.ExchangeRate
	}

	return exchangeRate, nil
}

// 合并为用户最近投注的币种
func (l *vipLogic) mergeToOneCurrency(cashback map[string]decimal.Decimal, rates map[string]string, targetCurrency string) decimal.Decimal {
	res := decimal.Zero
	for c, amount := range cashback {
		amount = amount.Div(decimal.RequireFromString(rates[c])).
			Mul(decimal.RequireFromString(rates[targetCurrency]))
	}
	return res
}

// 发送返现到kafka
func (l *vipLogic) sendCashbackToKafka(userId int64, amount decimal.Decimal) error {
	// todo: send to kafka
	return nil
}
