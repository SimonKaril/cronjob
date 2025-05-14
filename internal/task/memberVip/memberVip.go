package memberVip

import (
	"context"
	"git.168tzi.com/cash/common/metadata"
	"git.168tzi.com/cash/common/protocol/cashFlow"
	"git.168tzi.com/cash/common/protocol/currency"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/common/trace"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"github.com/pkg/errors"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/service"
	"time"
)

type vipLogic struct {
	ctx     context.Context
	svcCtx  *svc.ServiceContext
	nowTime int64
}

func NewVipLogic(svcCtx *svc.ServiceContext) *vipLogic {
	now := time.Now()
	var t time.Time
	if svcCtx.Config.Mode == service.DevMode || svcCtx.Config.Mode == service.TestMode {
		t = time.Date(now.Year(), now.Month(), now.Day(), now.Hour(), (now.Minute()/10)*10, 0, 0, now.Location())
	} else {
		t = time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
	}
	return &vipLogic{
		ctx:     trace.NewContextWithTrace(context.Background()),
		svcCtx:  svcCtx,
		nowTime: t.UnixMilli(),
	}
}

func (l *vipLogic) GetCompanyList() ([]*users.CompanyElementInfo, error) {
	companies, err := l.svcCtx.RpcCli.UserRpcClient().GetCompanyList(l.ctx, &users.GetCompanyListRequest{})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("GetCompanyList failed: %v", err)
		return nil, err
	}

	if companies.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Infof("GetCompanyList failed: %v", companies.BaseResp.Message)
		return nil, errors.New(companies.BaseResp.Message)
	}

	return companies.ElementList, nil
}

// 获取公司汇率
func (l *vipLogic) ListRate(company *users.CompanyElementInfo) (map[string]string, error) {
	// 尝试使用ctx传入字段信息
	rateCtx := metadata.SetOutgoingContextMetadataMap(l.ctx, map[string]interface{}{"Unscoped": true})
	rates, err := l.svcCtx.RpcCli.CurrencyRpcClient().ListManualExchangeRate(rateCtx, &currency.ListManualExchangeRateRequest{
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

func (l *vipLogic) GetUserLastDepositCurrency(userIds []int64) (map[int64]string, error) {
	// 获取用户最近充值币种
	req := &cashFlow.GetUsersLatestDepositCurrencyRequest{
		UserIds: userIds,
	}
	userCurrencyList, err := l.svcCtx.RpcCli.CashFlowRpcClient().GetUsersLatestDepositCurrency(l.ctx, req)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("GetUsersLatestDepositCurrency failed: %v", err)
		return nil, err
	}

	if userCurrencyList.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Infof("GetUsersLatestDepositCurrency failed: %v", userCurrencyList.BaseResp.Message)
		return nil, errors.New(userCurrencyList.BaseResp.Message)
	}

	logx.WithContext(l.ctx).Infof("userCurrencyList: %v", userCurrencyList.Currencies)

	return userCurrencyList.Currencies, nil
}
