// 该文件存放会员任务公用activity, 其他各自workflow的activity存放在各自的文件中
package memberVip

import (
	"context"
	"errors"

	"git.168tzi.com/cash/common/metadata"
	"git.168tzi.com/cash/common/protocol/cashFlow"
	"git.168tzi.com/cash/common/protocol/currency"
	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"github.com/shopspring/decimal"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/service"
	"go.temporal.io/sdk/log"
)

func (l *vipLogic) ListCompanyActivity(ctx context.Context) ([]*users.CompanyElementInfo, error) {
	logx.WithContext(l.ctx).Infof("ListCompanyActivity start")
	defer logx.WithContext(l.ctx).Infof("ListCompanyActivity end")
	resp, err := l.svcCtx.RpcCli.UserRpcClient().GetCompanyList(l.ctx, &users.GetCompanyListRequest{})
	if err != nil {
		logx.WithContext(l.ctx).Infof("ListCompanyActivity err(%v)", err)
		return nil, err
	}
	if resp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Infof("ListCompanyActivity err(%v)", resp.BaseResp.Message)
		return nil, errors.New(resp.BaseResp.Message)
	}
	return resp.ElementList, nil
}

func (l *vipLogic) SaveVipMemberActivity(ctx context.Context, vipMember *userGroup.VipMember) (*userGroup.VipMember, error) {
	logx.WithContext(l.ctx).Infof("SaveVipMemberActivity start for member(%d)", vipMember.UserId)
	defer logx.WithContext(l.ctx).Infof("SaveVipMemberActivity end for member(%d)", vipMember.UserId)
	resp, err := l.svcCtx.RpcCli.MemberVipRpcClient().SaveVipMember(l.ctx, &userGroup.SaveVipMemberRequest{VipMember: vipMember})
	if err != nil {
		logx.WithContext(l.ctx).Infof("SaveVipMemberActivity req(%v) err(%v)", vipMember, err)
		return nil, err
	}
	if resp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Infof("SaveVipMemberActivity req(%v) err(%v)", vipMember, resp.BaseResp.Message)
		return nil, errors.New(resp.BaseResp.Message)
	}
	return resp.VipMember, nil
}

func (l *vipLogic) CreateVipRewardActivity(ctx context.Context, nextLevel *userGroup.VipLevelWithConfig, member *userGroup.VipMemberWithLevelAndConfig) (*userGroup.CreateVipRewardResponse, error) {
	logx.WithContext(l.ctx).Infof("CreateVipRewardActivity start for member(%d)", member.VipMember.UserId)
	defer logx.WithContext(l.ctx).Infof("CreateVipRewardActivity end for member(%d)", member.VipMember.UserId)
	req := &userGroup.CreateVipRewardRequest{
		VipLevelId: nextLevel.VipLevel.Id,
		VipReward: &userGroup.VipReward{
			CompanyId:      member.VipMember.CompanyId,
			UserId:         member.VipMember.UserId,
			Level:          nextLevel.VipLevel.Level,
			VipLevelConfig: nextLevel.VipLevelConfig,
		},
	}
	resp, err := l.svcCtx.RpcCli.MemberVipRpcClient().CreateVipReward(l.ctx, req)
	if err != nil {
		logx.WithContext(l.ctx).Infof("CreateVipRewardActivity req(%v) err(%v)", req, err)
		return nil, err
	}
	if resp.BaseResp.Code != svcErr.Success && resp.BaseResp.Code != svcErr.SvcErrorExistRecord {
		logx.WithContext(l.ctx).Infof("CreateVipRewardActivity req(%v) err(%v)", req, resp.BaseResp.Message)
		return nil, errors.New(resp.BaseResp.Message)
	}
	return resp, nil
}

func (l *vipLogic) ListVipConfigActivity(ctx context.Context, companyIds []int64) (*userGroup.ListVipConfigResponse, error) {
	logx.WithContext(l.ctx).Infof("ListVipConfigActivity start for company(%v)", companyIds)
	defer logx.WithContext(l.ctx).Infof("ListVipConfigActivity end for company(%v)", companyIds)
	resp, err := l.svcCtx.RpcCli.MemberVipRpcClient().ListVipConfig(l.ctx, &userGroup.ListVipConfigRequest{CompanyIds: companyIds, ContainMemberNum: false, Pagination: &userGroup.Pagination{Page: 1, PageSize: 1000}})
	if err != nil {
		logx.WithContext(l.ctx).Infof("ListVipConfigActivity req(%v) err(%v)", companyIds, err)
		return nil, err
	}
	if resp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Infof("ListVipConfigActivity req(%v) err(%v)", companyIds, resp.BaseResp.Message)
		return nil, errors.New(resp.BaseResp.Message)
	}
	return resp, nil
}

func (l *vipLogic) GetExchangeRateActivity(ctx context.Context, company *users.Company) (map[string]decimal.Decimal, error) {
	logx.WithContext(l.ctx).Infof("GetExchangeRateActivity start for company(%s)", company.User.Account)
	defer logx.WithContext(l.ctx).Infof("GetExchangeRateActivity end for company(%s)", company.User.Account)
	exchangeRate := make(map[string]decimal.Decimal)
	currencyReq := &currency.ListManualExchangeRateRequest{
		Pagination:   &currency.Pagination{Page: 1, PageSize: 100},
		CompanyId:    company.User.Id,
		BaseCurrency: company.User.DefaultCurrency,
	}
	// 尝试使用ctx传入字段信息
	rateCtx := metadata.SetOutgoingContextMetadataMap(l.ctx, map[string]interface{}{"Unscoped": true})
	currencyResp, err := l.svcCtx.RpcCli.CurrencyRpcClient().ListManualExchangeRate(rateCtx, currencyReq)
	if err != nil {
		logx.WithContext(l.ctx).Infof("GetExchangeRateActivity req(%v) err(%v)", currencyReq, err)
		return nil, err
	}
	if currencyResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Infof("GetExchangeRateActivity req(%v) err(%v)", currencyReq, currencyResp.BaseResp.Message)
		return nil, errors.New(currencyResp.BaseResp.Message)
	}
	for _, v := range currencyResp.Info {
		exchangeRate[v.TargetCurrency] = decimal.RequireFromString(v.ExchangeRate)
	}
	return exchangeRate, nil
}

func (l *vipLogic) ChangeIsVipActivity(ctx context.Context, userId int64, isVip bool) (*users.User, error) {
	logx.WithContext(l.ctx).Infof("ChangeIsVipActivity start for user(%d) isVip(%v)", userId, isVip)
	defer logx.WithContext(l.ctx).Infof("ChangeIsVipActivity end for user(%d) isVip(%v)", userId, isVip)
	m, err := l.svcCtx.RpcCli.UserRpcClient().GetUserInfoByUserId(l.ctx, &users.GetUserInfoByUserIdRequest{UserId: userId})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("GetUserInfoByUserId err req(%v) err(%v)", userId, err)
		return nil, err
	}

	if m.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("GetUserInfoByUserId err req(%v) err(%v)", userId, err)
		return nil, errors.New(m.BaseResp.Message)
	}

	putMemberBasicInfoReq := &users.PutMemberBasicInfoRequest{
		UserId:   m.User.Id,
		Gender:   m.User.Gender,
		Birthday: m.User.Birthday,
		NickName: m.User.NickName,
		IsVip:    &isVip,
	}
	putMemberBasicInfoResp, err := l.svcCtx.RpcCli.UserRpcClient().PutMemberBasicInfo(l.ctx, putMemberBasicInfoReq)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("PutMemberBasicInfo err req(%v) err(%v)", putMemberBasicInfoReq, err)
		return nil, err
	}
	if putMemberBasicInfoResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("PutMemberBasicInfo err req(%v) err(%v)", putMemberBasicInfoReq, putMemberBasicInfoResp.Message)
		return nil, errors.New(putMemberBasicInfoResp.Message)
	}
	return m.User, nil
}

// 获取公司汇率
func (l *vipLogic) ListRate(company *users.CompanyElementInfo) (map[string]string, error) {
	logx.WithContext(l.ctx).Infof("ListRate start for company(%s)", company.Company.User.Account)
	defer logx.WithContext(l.ctx).Infof("ListRate end for company(%s)", company.Company.User.Account)
	// 尝试使用ctx传入字段信息
	rateCtx := metadata.SetOutgoingContextMetadataMap(l.ctx, map[string]interface{}{"Unscoped": true})
	rates, err := l.svcCtx.RpcCli.CurrencyRpcClient().GetManualExchangeRateHistoryList(rateCtx, &currency.GetManualExchangeRateHistoryListRequest{
		CompanyId:    company.Company.User.Id,
		BaseCurrency: company.Company.User.DefaultCurrency,
		Timestamp:    l.now.UnixMilli(),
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
	for _, rate := range rates.Data {
		exchangeRate[rate.TargetCurrency] = rate.ExchangeRate
	}

	return exchangeRate, nil
}

func (l *vipLogic) GetUserLastDepositCurrency(userIds []int64, startTimestamp, endTimestamp int64) (map[int64]string, error) {
	logx.WithContext(l.ctx).Infof("GetUserLastDepositCurrency start for %d users", len(userIds))
	defer logx.WithContext(l.ctx).Infof("GetUserLastDepositCurrency end for %d users", len(userIds))
	// 获取用户最近充值币种
	req := &cashFlow.GetUsersLatestDepositCurrencyRequest{
		UserIds:   userIds,
		StartTime: startTimestamp,
		EndTime:   endTimestamp,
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

	// 若存在指定时间范围内，用户无充值行为，则取最近一次充值的币种
	var (
		userIds2        = make([]int64, 0, len(userIds)/2)
		userCurrencyMap = make(map[int64]string, len(userCurrencyList.Currencies))
	)
	for _, userId := range userIds {
		c, ok := userCurrencyList.Currencies[userId]
		if !ok {
			userIds2 = append(userIds2, userId)
		}
		if ok {
			userCurrencyMap[userId] = c
		}
	}
	if len(userIds2) > 0 {
		req = &cashFlow.GetUsersLatestDepositCurrencyRequest{
			UserIds:   userIds2,
			StartTime: 0,
			EndTime:   endTimestamp,
		}
		userCurrencyList2, err := l.svcCtx.RpcCli.CashFlowRpcClient().GetUsersLatestDepositCurrency(l.ctx, req)
		if err != nil {
			logx.WithContext(l.ctx).Errorf("GetUsersLatestDepositCurrency fail to get latest deposit currency: %v, req: %+v", err, req)
			return nil, err
		}

		if userCurrencyList2.BaseResp.Code != svcErr.Success {
			logx.WithContext(l.ctx).Infof("GetUsersLatestDepositCurrency fail to get latest deposit currency, message: %v, req: %+v", userCurrencyList2.BaseResp.Message, req)
			return nil, errors.New(userCurrencyList2.BaseResp.Message)
		}

		logx.WithContext(l.ctx).Infof("userCurrencyList2: %v", userCurrencyList2.Currencies)
		for userId, userCurrency := range userCurrencyList2.Currencies {
			_, ok := userCurrencyMap[userId]
			if !ok {
				userCurrencyMap[userId] = userCurrency
			}
		}
	}

	return userCurrencyMap, nil
}

// convertAmountToTarget converts an amount from fromCurrency to toCurrency using the given rate map.
// The rate map is keyed by target currency code; each rate is the multiplier from base currency to that target
// (i.e. amount_in_target = amount_in_base * rate[target]). baseCurrency is the company default currency.
// If a currency is missing from the map, it is treated as the base (rate 1) for backward compatibility.
// If rates is nil, no conversion is applied (same-currency comparison assumed).
func convertAmountToTarget(amount decimal.Decimal, fromCurrency, toCurrency, baseCurrency string, rates map[string]decimal.Decimal) decimal.Decimal {
	if fromCurrency == toCurrency {
		return amount
	}
	if rates == nil {
		return amount
	}
	one := decimal.NewFromInt(1)
	rateFrom := one
	if fromCurrency != baseCurrency {
		if r, ok := rates[fromCurrency]; ok && !r.IsZero() {
			rateFrom = r
		}
	}
	rateTo := one
	if toCurrency != baseCurrency {
		if r, ok := rates[toCurrency]; ok {
			rateTo = r
		}
	}
	amountInBase := amount.Div(rateFrom)
	return amountInBase.Mul(rateTo)
}

func (l *vipLogic) LevelRetentionActivity(ctx context.Context, vipConfigs []*userGroup.VipLevelWithConfig, member *userGroup.VipMemberWithLevelAndConfig, exchangeRate map[string]decimal.Decimal, baseCurrency string) (*LevelRetentionResp, error) {
	logx.WithContext(l.ctx).Infof("LevelRetentionActivity start for member(%v)", member)
	defer logx.WithContext(l.ctx).Infof("LevelRetentionActivity end for member(%v)", member)
	changeIsVip, vipLevelConfig, startTimeStamp := false, member.VipLevelConfig, member.VipMember.LevelMaintainAt
	maintainPeriod := int64(vipLevelConfig.MaintainPeriod) * 24 * 60 * 60 * 1000
	if l.svcCtx.Config.Mode == service.DevMode || l.svcCtx.Config.Mode == service.TestMode {
		maintainPeriod = int64(vipLevelConfig.MaintainPeriod) * 10 * 60 * 1000 // 测试环境下10分钟为一天
	}
	logx.WithContext(l.ctx).Infof("Verifying maintainPeriod currTimeStamp(%d) startTimeStamp(%d) maintainPeriod(%d)", l.now, startTimeStamp, maintainPeriod)
	// 如果保级周期已到，验证保级规则
	now := l.now.UnixMilli()
	if (now - startTimeStamp) >= maintainPeriod {
		vipMember := member.VipMember
		vipMember.LevelMaintainAt = now
		maintainCashflow, _ := decimal.NewFromString(vipMember.PeriodCashFlow)
		// Resolve currencies: vip_member.currency for period cashflow, vip_level_config.currency for threshold.
		// Fallback to company base currency when not set (legacy or missing).
		memberCurrency := vipMember.Currency
		if memberCurrency == "" {
			memberCurrency = baseCurrency
		}
		configCurrency := vipLevelConfig.Currency
		if configCurrency == "" {
			configCurrency = baseCurrency
		}

		// Compare in a single currency: convert member's PeriodCashFlow to config's currency so we can compare with MaintainCashFlow.
		maintainCashflowInConfigCurrency := convertAmountToTarget(maintainCashflow, memberCurrency, configCurrency, baseCurrency, exchangeRate)
		maintainThreshold := decimal.RequireFromString(vipLevelConfig.MaintainCashFlow)

		if maintainCashflowInConfigCurrency.LessThan(maintainThreshold) {
			logx.WithContext(l.ctx).Infof("Cronjob VipLevelChange member downgrade for member(%v)", member)
			// 保级周期内流水不满足保级流水，降级
			vipMember.LevelUpdatedAt = now
			vipMember.DowngradeAt = now
			if member.CurrentLevel.Level == 1 {
				// 如果从vip降级为普通会员，更改MemberExtra中IsVip的值
				vipMember.CurrentLevelId = 0
				vipMember.TotalDeposit = decimal.Zero.String()
				vipMember.TotalCashFlow = decimal.Zero.String()
				changeIsVip = true
			} else {
				lowerLevelWithConfig := vipConfigs[member.CurrentLevel.Level-2]
				lowerConfig := lowerLevelWithConfig.VipLevelConfig
				vipMember.CurrentLevelId = lowerLevelWithConfig.VipLevel.Id
				// Copy requirement values and currency from the lower level config (no conversion).
				// Member’s stored amounts are then in the same currency as the level they’re on.
				vipMember.TotalDeposit = lowerConfig.TotalDeposit
				vipMember.TotalCashFlow = lowerConfig.CashFlowRequired
				if lowerConfig.Currency != "" {
					vipMember.Currency = lowerConfig.Currency
				} else {
					vipMember.Currency = baseCurrency
				}
			}
			// PeriodCashFlow is reset to zero; retention comparison already used converted value above.
			vipMember.PeriodCashFlow = decimal.Zero.String()
			return &LevelRetentionResp{Retent: false, ChangeIsVip: changeIsVip, VipMember: vipMember}, nil
		}
		vipMember.PeriodCashFlow = decimal.Zero.String()
		return &LevelRetentionResp{Retent: true, ChangeIsVip: changeIsVip, VipMember: vipMember}, nil
	}
	return &LevelRetentionResp{Retent: true, ChangeIsVip: changeIsVip, VipMember: nil}, nil
}

func (l *vipLogic) LevelPromotionActivity(logger log.Logger, nextLevel *userGroup.VipLevelWithConfig, member *userGroup.VipMemberWithLevelAndConfig, exchangeRate map[string]decimal.Decimal, baseCurrency string) (*LevelPromotionResp, error) {
	logger.Info("LevelPromotionActivity start for member", "member", member)
	defer logger.Info("LevelPromotionActivity end for member", "member", member)
	nextLevelRequirement, changeIsVip := nextLevel.VipLevelConfig, false

	logger.Info("VipLevelChange member", "member", member, "level", nextLevel)

	// Compare in a single currency: member amounts are in vip_member.currency, requirements in vip_level_config.currency.
	memberCurrency := member.VipMember.Currency
	if memberCurrency == "" {
		memberCurrency = baseCurrency
	}
	nextLevelCurrency := nextLevelRequirement.Currency
	if nextLevelCurrency == "" {
		nextLevelCurrency = baseCurrency
	}
	memberTotalDeposit := decimal.RequireFromString(member.VipMember.TotalDeposit)
	memberTotalCashFlow := decimal.RequireFromString(member.VipMember.TotalCashFlow)
	depositInNextCurrency := convertAmountToTarget(memberTotalDeposit, memberCurrency, nextLevelCurrency, baseCurrency, exchangeRate)
	cashFlowInNextCurrency := convertAmountToTarget(memberTotalCashFlow, memberCurrency, nextLevelCurrency, baseCurrency, exchangeRate)
	requiredDeposit := decimal.RequireFromString(nextLevelRequirement.TotalDeposit)
	requiredCashFlow := decimal.RequireFromString(nextLevelRequirement.CashFlowRequired)

	if depositInNextCurrency.LessThan(requiredDeposit) || cashFlowInNextCurrency.LessThan(requiredCashFlow) {
		return &LevelPromotionResp{Promoted: false, ChangeIsVip: changeIsVip, VipMember: nil}, nil
	}
	// 晋级
	vipMember := member.VipMember
	vipMember.LevelUpdatedAt = l.now.UnixMilli()
	vipMember.LevelMaintainAt = l.now.UnixMilli()
	vipMember.PeriodCashFlow = decimal.Zero.String()
	// Align member with new level's currency (same approach as downgrade: copy currency; store amounts in that currency).
	vipMember.Currency = nextLevelCurrency
	vipMember.TotalDeposit = depositInNextCurrency.String()
	vipMember.TotalCashFlow = cashFlowInNextCurrency.String()
	if vipMember.CurrentLevelId == 0 {
		changeIsVip = true
		vipMember.CompanyId = member.VipMember.CompanyId
	}
	vipMember.CurrentLevelId = nextLevel.VipLevel.Id
	return &LevelPromotionResp{Promoted: true, ChangeIsVip: changeIsVip, VipMember: vipMember}, nil
}
