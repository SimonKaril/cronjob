package memberVip

import (
	"git.168tzi.com/cash/common/protocol/currency"
	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"github.com/pkg/errors"
	"github.com/shopspring/decimal"
	"github.com/zeromicro/go-zero/core/logx"
)

func CashbackDistribution(ctx *svc.ServiceContext) {

	l := newVipLogic(ctx)

	// 1. 获取全平台公司列表
	companies, err := ctx.RpcCli.UserRpcClient().GetCompanyList(l.ctx, &users.GetCompanyListRequest{})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("GetCompanyList failed: %v", err)
		return
	}

	if companies.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("GetCompanyList failed: %v", companies.BaseResp.Message)
		return
	}

	for _, company := range companies.ElementList {
		// 2. 按公司分批获取未派发的返现记录
		cashbackList, err := l.listCashbackRecord(company)
		if err != nil || len(cashbackList) == 0 {
			continue
		}

		// 3. 按用户归类不同币种
		cashbackMap := make(map[int64]map[string]decimal.Decimal)
		for _, cashback := range cashbackList {
			if _, ok := cashbackMap[cashback.UserId]; !ok {
				cashbackMap[cashback.UserId] = make(map[string]decimal.Decimal)
			}
			cashbackMap[cashback.UserId][cashback.Currency] = decimal.RequireFromString(cashback.CashbackAmount)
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
		// 6. 派发返现
		// TODO: 派发返现 send to kafka

		// 7. 更新返现记录状态

	}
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
		logx.WithContext(l.ctx).Errorf("ListCashbackRecord failed: %v", cashbackList.BaseResp.Message)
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
		logx.WithContext(l.ctx).Errorf("ListManualExchangeRate failed: %v", rates.BaseResp.Message)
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
