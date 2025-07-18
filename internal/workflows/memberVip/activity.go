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

func (l *vipLogic) ListUserIdsByCompanyActivity(ctx context.Context, companyId int64) ([]int64, error) {
	logx.WithContext(l.ctx).Infof("ListUserIdsByCompanyActivity start for company(%d)", companyId)
	defer logx.WithContext(l.ctx).Infof("ListUserIdsByCompanyActivity end for company(%d)", companyId)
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

func (l *vipLogic) GetUserDepositActivity(ctx context.Context, members []*userGroup.VipMemberWithLevelAndConfig, exchangeRate map[string]decimal.Decimal) (map[int64]decimal.Decimal, error) {
	logx.WithContext(l.ctx).Infof("GetUserDepositActivity start for %d members", len(members))
	defer logx.WithContext(l.ctx).Infof("GetUserDepositActivity end for %d members", len(members))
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
			CreateTimeEnd:   l.now,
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

func (l *vipLogic) GetUserBetAmountActivity(ctx context.Context, members []*userGroup.VipMemberWithLevelAndConfig, exchangeRate map[string]decimal.Decimal, startTime base.StartTimeType, timezone string) (map[int64]decimal.Decimal, error) {
	logx.WithContext(l.ctx).Infof("GetUserBetAmountActivity start for %d members", len(members))
	defer logx.WithContext(l.ctx).Infof("GetUserBetAmountActivity end for %d members", len(members))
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
			end = l.now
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
	logx.WithContext(l.ctx).Infof("GetUserLastDepositCurrency start for %d users", len(userIds))
	defer logx.WithContext(l.ctx).Infof("GetUserLastDepositCurrency end for %d users", len(userIds))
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

func (l *vipLogic) LevelRetentionActivity(ctx context.Context, vipConfigs []*userGroup.VipLevelWithConfig, member *userGroup.VipMemberWithLevelAndConfig, betAmount decimal.Decimal) (*LevelRetentionResp, error) {
	logx.WithContext(l.ctx).Infof("LevelRetentionActivity start for member(%v)", member)
	defer logx.WithContext(l.ctx).Infof("LevelRetentionActivity end for member(%v)", member)
	changeIsVip, vipLevelConfig, startTimeStamp := false, member.VipLevelConfig, member.VipMember.LevelMaintainAt
	maintainPeriod := int64(vipLevelConfig.MaintainPeriod) * 24 * 60 * 60 * 1000
	if l.svcCtx.Config.Mode == service.DevMode || l.svcCtx.Config.Mode == service.TestMode {
		maintainPeriod = int64(vipLevelConfig.MaintainPeriod) * 10 * 60 * 1000 // 测试环境下10分钟为一天
	}
	logx.WithContext(l.ctx).Infof("Verifying maintainPeriod currTimeStamp(%d) startTimeStamp(%d) maintainPeriod(%d)", l.now, startTimeStamp, maintainPeriod)
	// 如果保级周期已到，验证保级规则
	if (l.now - startTimeStamp) >= maintainPeriod {
		vipMember := member.VipMember
		vipMember.LevelMaintainAt = l.now
		if betAmount.Round(2).LessThan(decimal.RequireFromString(vipLevelConfig.MaintainCashFlow)) {
			logx.WithContext(l.ctx).Infof("Cronjob VipLevelChange member downgrade for member(%v)", member)
			// 保级周期内流水不满足保级流水，降级
			vipMember.LevelUpdatedAt = l.now
			vipMember.DowngradeAt = l.now
			if member.CurrentLevel.Level == 1 {
				// 如果从vip降级为普通会员，更改MemberExtra中IsVip的值
				vipMember.CurrentLevelId = 0
				vipMember.TotalDeposit = decimal.Zero.String()
				vipMember.TotalCashFlow = decimal.Zero.String()
				changeIsVip = true
			} else {
				vipMember.CurrentLevelId = vipConfigs[member.CurrentLevel.Level-2].VipLevel.Id
				vipMember.TotalDeposit = vipConfigs[member.CurrentLevel.Level-2].VipLevelConfig.TotalDeposit
				vipMember.TotalCashFlow = vipConfigs[member.CurrentLevel.Level-2].VipLevelConfig.CashFlowRequired
			}
			return &LevelRetentionResp{Retent: false, ChangeIsVip: changeIsVip, VipMember: vipMember}, nil
		}
		return &LevelRetentionResp{Retent: true, ChangeIsVip: changeIsVip, VipMember: vipMember}, nil
	}
	return &LevelRetentionResp{Retent: true, ChangeIsVip: changeIsVip, VipMember: nil}, nil
}

func (l *vipLogic) LevelPromotionActivity(ctx context.Context, nextLevel *userGroup.VipLevelWithConfig, member *userGroup.VipMemberWithLevelAndConfig, deposit, betAmount decimal.Decimal) (*LevelPromotionResp, error) {
	logx.WithContext(l.ctx).Infof("LevelPromotionActivity start for member(%v)", member)
	defer logx.WithContext(l.ctx).Infof("LevelPromotionActivity end for member(%v)", member)
	nextLevelRequirement, changeIsVip := nextLevel.VipLevelConfig, false

	logx.WithContext(l.ctx).Infof("VipLevelChange member(%v) level(%v) deposit(%s) betAmount(%s)", member, nextLevel, deposit, betAmount)

	if deposit.Add(decimal.RequireFromString(member.VipMember.TotalDeposit)).LessThan(decimal.RequireFromString(nextLevelRequirement.TotalDeposit)) ||
		betAmount.Add(decimal.RequireFromString(member.VipMember.TotalCashFlow)).LessThan(decimal.RequireFromString(nextLevelRequirement.CashFlowRequired)) {
		return &LevelPromotionResp{Promoted: false, ChangeIsVip: changeIsVip, VipMember: nil}, nil
	}
	// 晋级
	vipMember := member.VipMember
	vipMember.LevelUpdatedAt = l.now
	vipMember.LevelMaintainAt = l.now
	vipMember.TotalDeposit = member.VipMember.TotalDeposit
	vipMember.TotalCashFlow = member.VipMember.TotalCashFlow
	if vipMember.CurrentLevelId == 0 {
		changeIsVip = true
		vipMember.CompanyId = member.VipMember.CompanyId
	}
	vipMember.CurrentLevelId = nextLevel.VipLevel.Id
	return &LevelPromotionResp{Promoted: true, ChangeIsVip: changeIsVip, VipMember: vipMember}, nil
}
