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

// convertAmountToTarget 按给定汇率将金额从 fromCurrency 转换为 toCurrency。
// rates 的 key 为目标币种代码，value 为从 base 到该币种的汇率（即 amount_in_target = amount_in_base * rate[target]）。
// baseCurrency 为公司默认币种；某币种不在 map 中时视为 base（汇率为 1）；rates 为 nil 时不转换（视为同币种比较）。
func convertAmountToTarget(amount decimal.Decimal, fromCurrency, toCurrency, baseCurrency string, rates map[string]decimal.Decimal) (decimal.Decimal, error) {
	if fromCurrency == toCurrency {
		return amount, nil
	}
	if rates == nil {
		return decimal.Zero, errors.New("rates is nil")
	}
	getRate := func(cur string) (decimal.Decimal, error) {
		if cur == baseCurrency {
			return decimal.NewFromInt(1), nil
		}
		r, ok := rates[cur]
		if !ok || r.IsZero() {
			return decimal.Zero, errors.New("not found in rates")
		}
		return r, nil
	}
	rateFrom, err := getRate(fromCurrency)
	if err != nil {
		return amount, errors.New("fromCurrency not found in rates")
	}
	rateTo, err := getRate(toCurrency)
	if err != nil {
		return amount, errors.New("toCurrency not found in rates")
	}
	return amount.Div(rateFrom).Mul(rateTo), nil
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
		// 确定币种：周期流水用 vip_member.currency，保级阈值用 vip_level_config.currency；未设置时回退为公司默认币种。
		memberCurrency := vipMember.Currency
		if memberCurrency == "" {
			memberCurrency = baseCurrency
		}
		configCurrency := vipLevelConfig.Currency
		if configCurrency == "" {
			configCurrency = baseCurrency
		}

		// 统一按等级配置币种比较：将会员 PeriodCashFlow 换算为等级配置币种后与 MaintainCashFlow 比较。
		maintainCashflowInConfigCurrency, err := convertAmountToTarget(maintainCashflow, memberCurrency, configCurrency, baseCurrency, exchangeRate)
		if err != nil {
			logx.WithContext(l.ctx).Errorf("convertAmountToTarget failed: %v", err)
			return nil, err
		}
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
				// 降级时直接复制下一档等级的要求与币种，不做换算；会员存储金额与当前等级币种一致。
				vipMember.TotalDeposit = lowerConfig.TotalDeposit
				vipMember.TotalCashFlow = lowerConfig.CashFlowRequired
				if lowerConfig.Currency != "" {
					vipMember.Currency = lowerConfig.Currency
				} else {
					vipMember.Currency = baseCurrency
				}
			}
			// 周期流水此处重置为 0；保级比较已在上面使用换算后的值。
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

	// 统一币种比较：会员金额为 vip_member.currency，下一档要求为 vip_level_config.currency。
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
	depositInNextCurrency, err := convertAmountToTarget(memberTotalDeposit, memberCurrency, nextLevelCurrency, baseCurrency, exchangeRate)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("convertAmountToTarget failed: %v", err)
		return nil, err
	}
	cashFlowInNextCurrency, err := convertAmountToTarget(memberTotalCashFlow, memberCurrency, nextLevelCurrency, baseCurrency, exchangeRate)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("convertAmountToTarget failed: %v", err)
		return nil, err
	}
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
	// 与降级一致：采用新等级币种，并将金额以该币种存储。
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
