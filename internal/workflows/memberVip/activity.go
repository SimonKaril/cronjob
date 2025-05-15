// 该文件存放会员任务公用activity, 其他各自workflow的activity存放在各自的文件中
package memberVip

import (
	"context"
	"errors"

	"git.168tzi.com/cash/common/metadata"
	"git.168tzi.com/cash/common/protocol/cashFlow"
	"git.168tzi.com/cash/common/protocol/currency"
	"git.168tzi.com/cash/common/protocol/games"
	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/cronjob/base"
	"github.com/shopspring/decimal"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/service"
)

func (l *vipLogic) ListCompanyActivity(ctx context.Context) ([]*users.CompanyElementInfo, error) {
	companies, err := l.svcCtx.RpcCli.UserRpcClient().GetCompanyList(l.ctx, &users.GetCompanyListRequest{})
	if err != nil {
		return nil, err
	}
	if companies.BaseResp.Code != svcErr.Success {
		return nil, errors.New(companies.BaseResp.Message)
	}
	return companies.ElementList, nil
}

func (l *vipLogic) listVipConfigActivity(ctx context.Context, companyId int64) (*userGroup.ListVipConfigResponse, error) {
	vipConfig, err := l.svcCtx.RpcCli.MemberVipRpcClient().ListVipConfig(l.ctx, &userGroup.ListVipConfigRequest{CompanyId: companyId, ContainMemberNum: false})
	if err != nil {
		return nil, err
	}
	if vipConfig.BaseResp.Code != svcErr.Success {
		return nil, errors.New(vipConfig.BaseResp.Message)
	}

	if len(vipConfig.VipLevelWithConfigs) == 0 {
		logx.WithContext(l.ctx).Infof("ListVipConfig empty for company(%s)", companyId)
		return nil, errors.New("")
	}
	return vipConfig, nil
}

func (l *vipLogic) listUserIdsByCompanyActivity(ctx context.Context, companyId int64) ([]int64, error) {
	listUserIdsResp, err := l.svcCtx.RpcCli.UserRpcClient().ListUserIdsByCompany(l.ctx, &users.ListUserIdsByCompanyRequest{CompanyId: []int64{companyId}})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("ListUserIdsByCompany rpc err req(%v) err(%v)", companyId, err)
		return nil, err
	}
	if listUserIdsResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("ListUserIdsByCompany rpc err req(%v) err(%v)", companyId, listUserIdsResp.BaseResp.Message)
		return nil, errors.New(listUserIdsResp.BaseResp.Message)
	}
	return listUserIdsResp.UserIds, nil
}

func (l *vipLogic) getExchangeRateActivity(ctx context.Context, company *users.Company) (map[string]decimal.Decimal, error) {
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
		return nil, err
	}
	if currencyResp.BaseResp.Code != svcErr.Success {
		return nil, errors.New(currencyResp.BaseResp.Message)
	}
	for _, v := range currencyResp.Info {
		exchangeRate[v.TargetCurrency] = decimal.RequireFromString(v.ExchangeRate)
	}
	return exchangeRate, nil
}

func (l *vipLogic) getUserDepositActivity(ctx context.Context, members []*userGroup.VipMemberWithLevelAndConfig, exchangeRate map[string]decimal.Decimal) (map[int64]decimal.Decimal, error) {
	currencies := make([]string, 0, len(exchangeRate))
	for c := range exchangeRate {
		currencies = append(currencies, c)
	}

	sumDepositReq := &cashFlow.SumAmountForUserDepositListRequest{
		UserDepositList: make([]*cashFlow.UserDepositListRequest, 0, len(members)),
	}

	for _, member := range members {
		sumDepositReq.UserDepositList = append(sumDepositReq.UserDepositList, &cashFlow.UserDepositListRequest{
			UserId:          member.VipMember.UserId,
			Currency:        currencies,
			CreateTimeStart: member.VipMember.DowngradeAt,
			CreateTimeEnd:   l.nowTime,
		})
	}
	depositResp, err := l.svcCtx.RpcCli.CashFlowRpcClient().SumAmountForUserDepositList(l.ctx, sumDepositReq)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("SumAmountForUserDeposit err req(%v) err(%v)", &sumDepositReq, err)
		return nil, err
	}
	if depositResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("SumAmountForUserDeposit err req(%v) err(%v)", &sumDepositReq, depositResp.BaseResp.Message)
		return nil, errors.New(depositResp.BaseResp.Message)
	}
	res := make(map[int64]decimal.Decimal)
	for userId, depositInfo := range depositResp.Sum {
		if depositInfo == nil {
			continue
		}
		res[userId] = decimal.Zero
		for c, amount := range depositInfo.Amount {
			if _, exist := exchangeRate[c]; !exist {
				continue
			}
			res[userId] = res[userId].Add(decimal.RequireFromString(amount).Div(exchangeRate[c]))
		}
	}
	return res, nil
}

func (l *vipLogic) getUserBetAmountActivity(ctx context.Context, members []*userGroup.VipMemberWithLevelAndConfig, exchangeRate map[string]decimal.Decimal, startTime base.StartTimeType, timezone string) (map[int64]decimal.Decimal, error) {
	betAmountReq := &games.SumValidBetAmountByUnionAllRequest{
		UserList: make([]*games.BetUserList, 0, len(members)),
	}
	for _, member := range members {
		var start, end int64
		if startTime == base.Maintain {
			start = member.VipMember.LevelMaintainAt
			end = l.getMaintainEndTime(member.VipMember.LevelMaintainAt, int64(member.VipLevelConfig.MaintainPeriod), timezone)
		} else if startTime == base.Downgrade {
			start = member.VipMember.DowngradeAt
			end = l.nowTime
		}
		betAmountReq.UserList = append(betAmountReq.UserList, &games.BetUserList{
			UserId:         member.VipMember.UserId,
			StartTimeStamp: start,
			EndTimeStamp:   end,
		})
	}
	betAmountResp, err := l.svcCtx.RpcCli.GamesRpcClient().SumValidBetAmountByUnionAll(l.ctx, betAmountReq)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("SumValidBetAmount err req(%v) err(%v)", betAmountReq, err)
		return nil, err
	}
	if betAmountResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("SumValidBetAmount err req(%v) err(%v)", betAmountReq, betAmountResp.BaseResp.Message)
		return nil, errors.New(betAmountResp.BaseResp.Message)
	}

	res := make(map[int64]decimal.Decimal)

	for _, betInfo := range betAmountResp.List {
		if _, exist := res[betInfo.UserId]; !exist {
			res[betInfo.UserId] = decimal.Zero
		}
		if _, exist := exchangeRate[betInfo.Currency]; !exist {
			continue
		}
		res[betInfo.UserId] = res[betInfo.UserId].Add(decimal.RequireFromString(betInfo.Amount).Div(exchangeRate[betInfo.Currency]))
	}

	return res, nil
}

func (l *vipLogic) levelRetentionActivity(ctx context.Context, vipConfigs []*userGroup.VipLevelWithConfig, member *userGroup.VipMemberWithLevelAndConfig, betAmount decimal.Decimal) (bool, error) {
	vipLevelConfig := member.VipLevelConfig
	startTimeStamp := member.VipMember.LevelMaintainAt
	maintainPeriod := int64(vipLevelConfig.MaintainPeriod) * 24 * 60 * 60 * 1000
	if l.svcCtx.Config.Mode == service.DevMode || l.svcCtx.Config.Mode == service.TestMode {
		maintainPeriod = int64(vipLevelConfig.MaintainPeriod) * 10 * 60 * 1000 // 测试环境下10分钟为一天
	}
	now := l.nowTime
	// 如果保级周期已到，验证保级规则
	if (now - startTimeStamp) >= maintainPeriod {
		vipMember := member.VipMember
		vipMember.LevelMaintainAt = now
		if betAmount.Round(2).LessThan(decimal.RequireFromString(vipLevelConfig.MaintainCashFlow)) {
			logx.WithContext(l.ctx).Infof("Cronjob VipLevelChange member(%v) downgrade", member)
			// 保级周期内流水不满足保级流水，降级
			vipMember.LevelUpdatedAt = now
			vipMember.DowngradeAt = now
			if member.CurrentLevel.Level == 1 {
				// 如果从vip降级为普通会员，更改MemberExtra中IsVip的值
				vipMember.CurrentLevelId = 0
				vipMember.TotalDeposit = decimal.Zero.String()
				vipMember.TotalCashFlow = decimal.Zero.String()
				_, err := l.changeIsVip(member.VipMember.UserId, false)
				if err != nil {
					return false, err
				}
			} else {
				vipMember.CurrentLevelId = vipConfigs[member.CurrentLevel.Level-2].VipLevel.Id
				vipMember.TotalDeposit = vipConfigs[member.CurrentLevel.Level-2].VipLevelConfig.TotalDeposit
				vipMember.TotalCashFlow = vipConfigs[member.CurrentLevel.Level-2].VipLevelConfig.CashFlowRequired
			}
			resp, err := l.svcCtx.RpcCli.MemberVipRpcClient().SaveVipMember(l.ctx, &userGroup.SaveVipMemberRequest{VipMember: vipMember})
			if err != nil {
				logx.WithContext(l.ctx).Errorf("SaveVipMember err req(%v) err(%v)", vipMember, err)
				return false, err
			}
			if resp.BaseResp.Code != svcErr.Success {
				logx.WithContext(l.ctx).Errorf("SaveVipMember err req(%v) err(%v)", vipMember, resp.BaseResp.Message)
				return false, errors.New(resp.BaseResp.Message)
			}
			member.VipMember = resp.VipMember
			return false, nil
		}
		resp, err := l.svcCtx.RpcCli.MemberVipRpcClient().SaveVipMember(l.ctx, &userGroup.SaveVipMemberRequest{VipMember: vipMember})
		if err != nil {
			logx.WithContext(l.ctx).Errorf("SaveVipMember err req(%v) err(%v)", vipMember, err)
			return false, err
		}
		if resp.BaseResp.Code != svcErr.Success {
			logx.WithContext(l.ctx).Errorf("SaveVipMember err req(%v) err(%v)", vipMember, resp.BaseResp.Message)
			return false, errors.New(resp.BaseResp.Message)
		}
		member.VipMember = resp.VipMember
		return true, nil
	}
	return true, nil
}

func (l *vipLogic) levelPromotionActivity(ctx context.Context, nextLevel *userGroup.VipLevelWithConfig, member *userGroup.VipMemberWithLevelAndConfig, deposit, betAmount decimal.Decimal) (bool, error) {
	nextLevelRequirement := nextLevel.VipLevelConfig

	now := l.nowTime

	logx.WithContext(l.ctx).Infof("VipLevelChange for member(%d) to level(%d) with deposit(%s) betAmount(%s)",
		member.VipMember.UserId, nextLevel.VipLevel.Id, deposit.String(), betAmount.String())

	if deposit.Add(decimal.RequireFromString(member.VipMember.TotalDeposit)).LessThan(decimal.RequireFromString(nextLevelRequirement.TotalDeposit)) {
		return false, nil
	}

	if betAmount.Add(decimal.RequireFromString(member.VipMember.TotalCashFlow)).LessThan(decimal.RequireFromString(nextLevelRequirement.CashFlowRequired)) {
		return false, nil
	}

	createVipRewardReq := &userGroup.CreateVipRewardRequest{
		VipLevelId: nextLevel.VipLevel.Id,
		VipReward: &userGroup.VipReward{
			CompanyId:      member.VipMember.CompanyId,
			UserId:         member.VipMember.UserId,
			Level:          nextLevel.VipLevel.Level,
			VipLevelConfig: nextLevelRequirement,
		},
	}
	createVipRewardResp, err := l.svcCtx.RpcCli.MemberVipRpcClient().CreateVipReward(l.ctx, createVipRewardReq)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("CreateVipReward err req(%v) err(%v)", &createVipRewardReq, err)
		return false, err
	}
	if createVipRewardResp.BaseResp.Code != svcErr.Success && createVipRewardResp.BaseResp.Code != svcErr.SvcErrorExistRecord {
		logx.WithContext(l.ctx).Errorf("CreateVipReward err req(%v) err(%v)", &createVipRewardReq, createVipRewardResp.BaseResp.Message)
		return false, errors.New(createVipRewardResp.BaseResp.Message)
	}
	logx.WithContext(l.ctx).Infof("Cronjob VipLevelChange CreateVipReward req(%v) resp(%v)", createVipRewardReq, createVipRewardResp)
	// 晋级
	vipMember := member.VipMember
	vipMember.LevelUpdatedAt = now
	vipMember.LevelMaintainAt = now
	vipMember.TotalDeposit = member.VipMember.TotalDeposit
	vipMember.TotalCashFlow = member.VipMember.TotalCashFlow
	if createVipRewardResp.BaseResp.Code != svcErr.SvcErrorExistRecord {
		vipMember.HighestVipType = nextLevel.VipLevel.VipType
	}
	if vipMember.CurrentLevelId == 0 {
		// 更改MemberExtra中IsVip的值
		user, err := l.changeIsVip(member.VipMember.UserId, true)
		if err != nil {
			return false, err
		}
		// 如果是从普通会员升级到Vip，需要新建VipMember记录
		vipMember.CompanyId = member.VipMember.CompanyId
		vipMember.UserId = user.Id
		vipMember.AgentId = user.AgentId
		vipMember.AccountName = user.Account
	}
	vipMember.CurrentLevelId = nextLevel.VipLevel.Id
	resp, err := l.svcCtx.RpcCli.MemberVipRpcClient().SaveVipMember(l.ctx, &userGroup.SaveVipMemberRequest{VipMember: vipMember})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("SaveVipMember err req(%v) err(%v)", vipMember, err)
		return false, err
	}
	if resp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("SaveVipMember err req(%v) err(%v)", vipMember, resp.BaseResp.Message)
		return false, errors.New(resp.BaseResp.Message)
	}
	logx.WithContext(l.ctx).Infof("Cronjob VipLevelChange SaveVipMember req(%v) resp(%v)", vipMember, resp)
	member.VipMember = resp.VipMember
	return true, nil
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
