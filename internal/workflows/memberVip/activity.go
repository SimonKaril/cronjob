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
)

func (l *vipLogic) ListCompanyActivity(ctx context.Context) ([]*users.CompanyElementInfo, error) {
	logx.WithContext(l.ctx).Infof("ListCompanyActivity start")
	defer logx.WithContext(l.ctx).Infof("ListCompanyActivity end")
	companies, err := l.svcCtx.RpcCli.UserRpcClient().GetCompanyList(l.ctx, &users.GetCompanyListRequest{})
	if err != nil {
		return nil, err
	}
	if companies.BaseResp.Code != svcErr.Success {
		return nil, errors.New(companies.BaseResp.Message)
	}
	return companies.ElementList, nil
}

func (l *vipLogic) SaveVipMemberActivity(ctx context.Context, vipMember *userGroup.VipMember) (*userGroup.VipMember, error) {
	logx.WithContext(l.ctx).Infof("SaveVipMemberActivity start for member(%d)", vipMember.UserId)
	defer logx.WithContext(l.ctx).Infof("SaveVipMemberActivity end for member(%d)", vipMember.UserId)
	resp, err := l.svcCtx.RpcCli.MemberVipRpcClient().SaveVipMember(l.ctx, &userGroup.SaveVipMemberRequest{VipMember: vipMember})
	if err != nil {
		return nil, err
	}
	if resp.BaseResp.Code != svcErr.Success {
		return nil, errors.New(resp.BaseResp.Message)
	}
	return resp.VipMember, nil
}

func (l *vipLogic) CreateVipRewardActivity(ctx context.Context, vipReward *userGroup.CreateVipRewardRequest) (*userGroup.CreateVipRewardResponse, error) {
	logx.WithContext(l.ctx).Infof("CreateVipRewardActivity start for member(%d)", vipReward.VipReward.UserId)
	defer logx.WithContext(l.ctx).Infof("CreateVipRewardActivity end for member(%d)", vipReward.VipReward.UserId)
	resp, err := l.svcCtx.RpcCli.MemberVipRpcClient().CreateVipReward(l.ctx, vipReward)
	if err != nil {
		return nil, err
	}
	if resp.BaseResp.Code != svcErr.Success && resp.BaseResp.Code != svcErr.SvcErrorExistRecord {
		return nil, errors.New(resp.BaseResp.Message)
	}
	return resp, nil
}

func (l *vipLogic) ListVipConfigActivity(ctx context.Context, companyId int64) (*userGroup.ListVipConfigResponse, error) {
	logx.WithContext(l.ctx).Infof("ListVipConfigActivity start for company(%d)", companyId)
	defer logx.WithContext(l.ctx).Infof("ListVipConfigActivity end for company(%d)", companyId)
	vipConfig, err := l.svcCtx.RpcCli.MemberVipRpcClient().ListVipConfig(l.ctx, &userGroup.ListVipConfigRequest{CompanyId: companyId, ContainMemberNum: false})
	if err != nil {
		return nil, err
	}
	if vipConfig.BaseResp.Code != svcErr.Success {
		return nil, errors.New(vipConfig.BaseResp.Message)
	}

	if len(vipConfig.VipLevelWithConfigs) == 0 {
		logx.WithContext(l.ctx).Infof("ListVipConfig empty for company(%s)", companyId)
		return nil, nil
	}
	return vipConfig, nil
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
			CreateTimeEnd:   l.nowTime(),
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
			end = l.nowTime()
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
