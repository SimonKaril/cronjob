package agent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"git.168tzi.com/cash/common/idMaker"
	"git.168tzi.com/cash/common/protocol/cashFlow"
	"git.168tzi.com/cash/common/protocol/currency"
	"git.168tzi.com/cash/common/protocol/games"
	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/common/utils"
	"git.168tzi.com/cash/cronjob/base"
	"github.com/samber/lo"
	"github.com/shopspring/decimal"
	"github.com/zeromicro/go-zero/core/logx"
)

func (l *agentLogic) FetchAgentCommissionReportPushInfo(ctx context.Context, commissionDateMilli int64, companyId int64) ([]*userGroup.ListAgentCommissionReportPushInfoItem, error) {
	stream, err := l.svcCtx.RpcCli.AgentCommissionRpcClient().StreamAgentCommissionReportPushInfo(l.ctx, &userGroup.StreamAgentCommissionReportPushInfoRequest{
		CommissionDate: commissionDateMilli,
		CompanyId:      companyId,
	})
	if err != nil {
		return nil, err
	}
	details := make([]*userGroup.ListAgentCommissionReportPushInfoItem, 0)
	for {
		resp, err := stream.Recv()
		if err != nil {
			if err == io.EOF {
				break
			}
			return nil, err
		}
		if resp.BaseResp.Code != svcErr.Success {
			return nil, errors.New(resp.BaseResp.Message)
		}
		details = append(details, resp.Items...)
	}
	return details, nil
}

func (l *agentLogic) FetchAgentLevelsCommissionRebateSetting(ctx context.Context, companyId int64) ([]*userGroup.AgentLevelsCommissionRebateSetting, error) {
	resp, err := l.svcCtx.RpcCli.AgentCommissionRpcClient().ListAgentLevelsCommissionRebateSetting(l.ctx, &userGroup.ListAgentLevelsCommissionRebateSettingRequest{
		CompanyId: companyId,
		Pagination: &userGroup.Pagination{
			Page:     1,
			PageSize: 2000,
		},
		Currency: "",
	})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("fetchAgentLevelsCommissionRebateSetting rpc error: %s", err.Error())
		return nil, err
	}
	if resp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("fetchAgentLevelsCommissionRebateSetting rpc code error, BaseResp: %+v", resp.BaseResp)
		return nil, errors.New(resp.BaseResp.Message)
	}
	return resp.List, nil
}

func (l *agentLogic) FetchAgentCommissionRebateSetting(ctx context.Context, companyId int64) ([]*userGroup.AgentCommissionRebateSetting, error) {
	resp, err := l.svcCtx.RpcCli.AgentCommissionRpcClient().ListAgentCommissionRebateSetting(l.ctx, &userGroup.ListAgentCommissionRebateSettingRequest{
		CompanyId: companyId,
		Pagination: &userGroup.Pagination{
			Page:     1,
			PageSize: 1000,
		},
	})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("fetchAgentCommissionRebateSetting rpc error: %s, companyId: %v", err.Error(), companyId)
		return nil, err
	}
	if resp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("fetchAgentCommissionRebateSetting rpc code error, BaseResp: %+v, companyId: %v", resp.BaseResp, companyId)
		return nil, errors.New(resp.BaseResp.Message)
	}
	return resp.List, nil
}

func (l *agentLogic) FetchUserInfoByUserId(ctx context.Context, userId int64) (*users.User, error) {
	resp, err := l.svcCtx.RpcCli.UserRpcClient().GetUserInfoByUserId(l.ctx, &users.GetUserInfoByUserIdRequest{UserId: userId})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("fetchUserInfoByUserId rpc error, err: %v, userId: %v", err, userId)
		return nil, err
	}
	if resp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("fetchUserInfoByUserId code error, resp: %+v, userId: %v", resp.BaseResp, userId)
		return nil, errors.New(resp.BaseResp.Message)
	}
	return resp.User, nil
}

func (l *agentLogic) GenerateAgentCommissionRebatesInfo(
	ctx context.Context,
	activeNumberSetting *userGroup.ActiveNumberSetting,
	rebatesTotal []*userGroup.AgentCommissionRebateProductTotal,
	extraCommissionDetails []*userGroup.ExtraCommissionDetail,
) error {
	resp, err := l.svcCtx.RpcCli.AgentCommissionRpcClient().GenerateAgentCommissionRebatesInfo(l.ctx, &userGroup.GenerateAgentCommissionRebatesInfoRequest{
		Extra: &userGroup.GenerateAgentCommissionRebatesInfoRequestExtra{
			ExchageRates:                   l.agentCommissionData.exchangeRates,
			AgentExtraCommissionSettings:   l.agentCommissionData.settings,
			AgentCommissionRebatesSettings: l.agentCommissionData.rebateSettings,
			ActiveNumberSetting:            activeNumberSetting,
		},
		RebatesTotal:           rebatesTotal,
		ExtraCommissionDetails: extraCommissionDetails,
	})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("generateAgentCommissionRebatesInfo fail to insert rebate info, error: %v", err)
		return err
	}
	if resp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("generateAgentCommissionRebatesInfo code error, BaseResp: %+v", resp.BaseResp)
		return errors.New(resp.BaseResp.Message)
	}
	logx.WithContext(l.ctx).Info("generateAgentCommissionRebatesInfo successful")
	return nil
}

func (l *agentLogic) GetCurrenciesActivity(ctx context.Context, companyId, startTime, endTime int64) ([]string, error) {
	cmpResp, err := l.svcCtx.RpcCli.UserRpcClient().GetUserInfoByUserId(l.ctx,
		&users.GetUserInfoByUserIdRequest{
			UserId: companyId,
		})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("getCurrencies GetUserInfoByUserId error: %s, userId: %v", err.Error(), companyId)
		return nil, nil
	}
	if cmpResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("getCurrencies code users GetUserInfoByUserId rpc error, baseresp: %+v", cmpResp.BaseResp)
		return nil, nil
	}
	depositOrderCurrenciesResp, err := l.svcCtx.RpcCli.CashFlowRpcClient().GetCompanyDepositOrderCurrencies(l.ctx,
		&cashFlow.GetCompanyDepositOrderCurrenciesRequest{
			CompanyId: companyId,
			StartTime: startTime,
			EndTime:   endTime})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("getCurrencies GetUserInfoByUserId error: %s, userId: %v", err.Error(), companyId)
		return nil, nil
	}
	if depositOrderCurrenciesResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("getCurrencies code cashflow depositOrderCurrenciesResp rpc error, baseresp: %+v", depositOrderCurrenciesResp.BaseResp)
		return nil, nil
	}
	cmpBetCurrenciesResp, err := l.svcCtx.RpcCli.GamesRpcClient().GetCompanyUserBetUsedCurrencies(l.ctx,
		&games.GetCompanyUserBetUsedCurrenciesRequest{
			CompanyIds: []int64{companyId},
			StartTime:  startTime,
			EndTime:    endTime})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("getCurrencies GetCompanyUserBetUsedCurrencies error: %s, userId: %v", err.Error(), companyId)
		return nil, nil
	}
	if cmpBetCurrenciesResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("getCurrencies code games GetCompanyUserBetUsedCurrencies rpc error, baseresp: %+v", cmpBetCurrenciesResp.BaseResp)
		return nil, nil
	}

	//数据合并
	currencies := make([]string, 0)
	if cmpResp.User != nil && len(cmpResp.User.OpenCurrency) > 0 {
		currencies = append(currencies, cmpResp.User.OpenCurrency...)
	}

	if len(depositOrderCurrenciesResp.Currencies) > 0 {
		currencies = append(currencies, depositOrderCurrenciesResp.Currencies...)
	}

	if len(cmpBetCurrenciesResp.List) > 0 {
		for _, v := range cmpBetCurrenciesResp.List {
			if v.CompanyId == companyId {
				currencies = append(currencies, v.Currencies...)
				break
			}
		}
	}

	return lo.Uniq(currencies), nil
}

// 获取指定时间段汇率
func (l *agentLogic) GetExchengeRatesActivity(ctx context.Context, companyId, endTimestampMilli int64) ([]*userGroup.ExchageRate, error) {
	currencyResp, err := l.svcCtx.RpcCli.CurrencyRpcClient().GetManualExchangeRateHistoryCombination(l.ctx,
		&currency.GetManualExchangeRateHistoryCombinationRequest{
			CompanyId: companyId,
			Timestamp: endTimestampMilli,
		})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("getExchengeRates error: %v, companyId: %v, "+
			"endTimestampMilli: %v", err, companyId, endTimestampMilli)
		return nil, err
	}
	if currencyResp != nil && currencyResp.BaseResp != nil && currencyResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("getExchengeRates code error, baseresp: %+v", currencyResp)
		return nil, errors.New(currencyResp.BaseResp.Message)
	}

	exchageRates := []*userGroup.ExchageRate{}
	for _, rate := range currencyResp.Data {
		if rate == nil {
			continue
		}
		rateModel := userGroup.ExchageRate{
			CompanyId:    rate.CompanyId,
			CurrencyBuy:  rate.TargetCurrency,
			CurrencySell: rate.BaseCurrency,
			ExchangeRate: rate.ExchangeRate,
		}
		exchageRates = append(exchageRates, &rateModel)
	}

	return exchageRates, nil
}

// 获取指定公司下所有代理信息, 并按照总代理分组
func (l *agentLogic) GetUserInfosByCompanyIdActivity(ctx context.Context, companyId int64, startTimeStamp, endTimeStamp int64) (map[int64][]*users.User, error) {
	allAgentResp, err := l.svcCtx.RpcCli.UserRpcClient().ListAllAgent(l.ctx,
		&users.ListAllAgentRequest{
			CompanyId:        companyId,
			CreatedStartTime: startTimeStamp,
			CreatedEndTime:   endTimeStamp,
		})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("getUserInfosByCompanyId fail to list all agents by companyId, "+
			"error: %v, companyId: %v", err, companyId)
		return nil, err
	}
	if allAgentResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("getUserInfosByCompanyId code baseResp: %+v", allAgentResp.BaseResp)
		return nil, errors.New(allAgentResp.BaseResp.Message)
	}

	m := make(map[int64]*users.User, len(allAgentResp.Agents))
	agentLevelOnes := []int64{}
	for idx, agent := range allAgentResp.Agents {
		if agent == nil {
			continue
		}
		if agent.AgentLevel == int32(users.AgentLevel_AgentLevelOne) {
			agentLevelOnes = append(agentLevelOnes, agent.Id)
		}
		m[agent.Id] = allAgentResp.Agents[idx]
	}

	// 获取分成模式为代理返佣金的一级代理数据
	// 一级代理下的下级代理分成模式与一级代理相同
	agentLevelOnesResp, err := l.svcCtx.RpcCli.UserRpcClient().GetUserIdsByDividendMode(l.ctx, &users.GetUserIdsByDividendModeRequest{
		UserIds:       agentLevelOnes,
		DividendModes: []users.DividendMode{users.DividendMode_DividendModeCommission},
	})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("getUserInfosByCompanyId fail to list user ids by dividendMode, "+
			"err: %v, agentLevelOnes: %v, ", err, agentLevelOnes)
		return nil, err
	}
	if agentLevelOnesResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("getUserInfosByCompanyId list user ids by dividendMode code error: %+v", agentLevelOnesResp.BaseResp)
		return nil, errors.New(agentLevelOnesResp.BaseResp.Message)
	}

	agentLevelOnes = lo.Intersect(agentLevelOnesResp.UserIds, agentLevelOnes)

	agetnLevelOneMap := map[int64][]*users.User{}
	for _, agentLevelOne := range agentLevelOnes {
		for _, user := range m {
			if user == nil {
				continue
			}

			if lo.Contains(user.Agents, agentLevelOne) || user.Id == agentLevelOne { // 一级代理
				agentLevelOneVal, ok := agetnLevelOneMap[agentLevelOne]
				if ok {
					agentLevelOneVal = append(agentLevelOneVal, user)
					agetnLevelOneMap[agentLevelOne] = agentLevelOneVal
				} else {
					agetnLevelOneMap[agentLevelOne] = []*users.User{user}
				}
			}
		}
	}
	m = nil

	return agetnLevelOneMap, nil
}

type CheckCommissionDetailsResp struct {
	SumValidBetAmountInfo []games.SumValidBetAmountInfo
	DepositInfo           []DepositInfo
}

// 校验返佣信息是否已全部推送
func (l *agentLogic) CheckCommissionDetailsActivity(ctx context.Context, agents []*users.User) (*CheckCommissionDetailsResp, error) {
	if len(l.agentCommissionData.currencies) == 0 || len(l.agentCommissionData.detailsMap) == 0 {
		return nil, nil
	}
	// 校验是否已推送所有数据
	var (
		betUserList             = []*games.BetUserList{}
		sumAmountForDepositList = []*cashFlow.SumAmountForDepositParam{}
		startTimestampMilli     = l.agentCommissionData.commissionDate.UnixMilli()
		endTimestampMilli       = l.agentCommissionData.commissionDate.AddDate(0, 1, 0).UnixMilli()
	)
	for _, agentInfo := range agents {
		if agentInfo == nil {
			continue
		}
		diffCurrencys := []string{}
		detailsVal, ok := l.agentCommissionData.detailsMap[agentInfo.Id]
		if !ok {
			diffCurrencys = l.agentCommissionData.currencies
		} else {
			currencysRoprt := []string{}
			for _, detail := range detailsVal {
				currencysRoprt = append(currencysRoprt, detail.Currency)
			}
			currencysRoprt = lo.Uniq(currencysRoprt)
			diffCurrencys, _ = lo.Difference(l.agentCommissionData.currencies, currencysRoprt)
		}

		if len(diffCurrencys) == 0 {
			continue
		}

		for _, diffCurrency := range diffCurrencys {
			betUserList = append(betUserList, &games.BetUserList{
				UserId:         agentInfo.Id,
				Currency:       diffCurrency,
				StartTimeStamp: startTimestampMilli,
				EndTimeStamp:   endTimestampMilli,
			})
			sumAmountForDepositList = append(sumAmountForDepositList, &cashFlow.SumAmountForDepositParam{
				UserId:              agentInfo.Id,
				Currency:            diffCurrency,
				DepositConfigIdList: nil,
				CreateTimeStart:     startTimestampMilli,
				CreateTimeEnd:       endTimestampMilli,
			})
		}
	}

	var (
		userBetInfo  = []games.SumValidBetAmountInfo{}
		depositInfos = []DepositInfo{}
	)

	// 校验该币种是否有发生充值、下注等交易行为
	if len(betUserList) > 0 {
		gamesReq := games.SumValidBetAmountRequest{UserList: betUserList}
		sumValidBetAmountResp, err := l.svcCtx.RpcCli.GamesRpcClient().SumValidBetAmount(l.ctx, &gamesReq)
		if err != nil {
			logx.WithContext(l.ctx).Errorf("checkCommissionDetails games RPC sum valid bet amount error: %s,betUserList: %+v", err.Error(), betUserList)
			return nil, err
		}
		if sumValidBetAmountResp == nil {
			return nil, errors.New("checkCommissionDetails response nil error")
		}
		if sumValidBetAmountResp.BaseResp.Code != svcErr.Success {
			logx.WithContext(l.ctx).Errorf("checkCommissionDetails code error in sum valid bet amount from games, code: %v,"+
				" betUserList: %+v", sumValidBetAmountResp.BaseResp.Code, betUserList)
			return nil, errors.New(sumValidBetAmountResp.BaseResp.Message)
		}

		for idx, betInfo := range sumValidBetAmountResp.List {
			if betInfo == nil || betInfo.Amount == "" {
				continue
			}
			amount := decimal.Zero
			if betInfo.Amount != "" {
				amount, err = decimal.NewFromString(betInfo.Amount)
				if err != nil {
					logx.WithContext(l.ctx).Errorf("checkCommissionDetails parse bet amount error: %s, amount: %s, betInfo: %+v", err.Error(), betInfo.Amount, betInfo)
					return nil, err
				}
			}

			if amount.Equal(decimal.Zero) {
				continue
			}
			userBetInfo = append(userBetInfo, *sumValidBetAmountResp.List[idx])
		}
	}

	// 校验用户指定币种是否发生过交易行为
	if len(sumAmountForDepositList) > 0 {
		cashFlowReq := cashFlow.SumAmountForDepositRequest{List: sumAmountForDepositList}
		cashFLowResp, err := l.svcCtx.RpcCli.CashFlowRpcClient().SumAmountForDeposit(l.ctx, &cashFlowReq)
		if err != nil {
			logx.WithContext(l.ctx).Errorf("checkCommissionDetails fail to get deposit info from cashFlow, sumAmountForDepositList: %+v", sumAmountForDepositList)
			return nil, err
		}
		if cashFLowResp.BaseResp.Code != svcErr.Success {
			logx.WithContext(l.ctx).Errorf("checkCommissionDetails code error in get deposit info from cashFlow, code: %v,"+
				" sumAmountForDepositList: %+v", cashFLowResp.BaseResp.Code, sumAmountForDepositList)
			return nil, errors.New(cashFLowResp.BaseResp.Message)
		}
		if len(cashFLowResp.List) == 0 {
			return &CheckCommissionDetailsResp{SumValidBetAmountInfo: userBetInfo}, nil
		}
		for _, sumAmountForDeposit := range cashFLowResp.List {
			if sumAmountForDeposit == nil || sumAmountForDeposit.Sum == "" {
				continue
			}
			deposit := decimal.Zero
			if sumAmountForDeposit.Sum != "" {
				deposit, err = decimal.NewFromString(sumAmountForDeposit.Sum)
				if err != nil {
					logx.WithContext(l.ctx).Errorf("checkCommissionDetails fail to parse deposit info from cashFlow, sumAmountForDeposit.Sum: %v", sumAmountForDeposit.Sum)
					return nil, err
				}
			}
			if deposit.GreaterThan(decimal.Zero) {
				if sumAmountForDeposit.Param == nil {
					logx.WithContext(l.ctx).Infof("checkCommissionDetails param is nil in cashFlow, sumAmountForDeposit.Sum: %v", sumAmountForDeposit.Sum)
				}
				depositInfos = append(depositInfos, DepositInfo{
					UserId:   sumAmountForDeposit.Param.UserId,
					Currency: sumAmountForDeposit.Param.Currency,
					Amount:   sumAmountForDeposit.Sum,
				})
			}
		}
	}
	return &CheckCommissionDetailsResp{
		SumValidBetAmountInfo: userBetInfo,
		DepositInfo:           depositInfos,
	}, nil
}

type GenerateRebateModelResp struct {
	AgentCommissionRebateProductTotals []*userGroup.AgentCommissionRebateProductTotal
	UserMap                            map[int64]*users.User
	ActiveNumberSetting                map[int64]*userGroup.ActiveNumberSetting
}

// 计算总盈亏、退水、活动金
func (l *agentLogic) GenerateRebateModelActivity(ctx context.Context, agentInfos []*users.User) (GenerateRebateModelResp, error) {

	if len(l.agentCommissionData.detailsMap) == 0 {
		return GenerateRebateModelResp{}, nil
	}
	userMap := make(map[int64]*users.User, len(agentInfos))
	for _, agentInfo := range agentInfos {
		if agentInfo == nil {
			continue
		}
		userMap[agentInfo.Id] = agentInfo
	}
	// key: 卖出币种-买入币种
	exchageRatesMap := make(map[string]*userGroup.ExchageRate, len(l.agentCommissionData.exchangeRates))
	for idx, exchageRate := range l.agentCommissionData.exchangeRates {
		key := getExchangeKey(exchageRate.CurrencySell, exchageRate.CurrencyBuy)
		if strings.EqualFold(exchageRate.CurrencySell, exchageRate.CurrencyBuy) {
			exchageRatesMap[key] = &userGroup.ExchageRate{
				CompanyId:    exchageRate.CompanyId,
				CurrencyBuy:  exchageRate.CurrencyBuy,
				CurrencySell: exchageRate.CurrencySell,
				ExchangeRate: decimal.NewFromInt(1).String(),
			}
		} else {
			exchageRatesMap[key] = l.agentCommissionData.exchangeRates[idx]
		}
	}

	var (
		rebateModels           = make([]*userGroup.AgentCommissionRebateProductTotal, 0)
		activeNumberSettingMap = map[int64]*userGroup.ActiveNumberSetting{} // key: companyId
	)
	for _, agentInfo := range agentInfos {
		if agentInfo == nil || agentInfo.UserType != int32(users.UserType_UserTypeAgent) {
			continue
		}

		companyMode := agentInfo.CompanyMode
		agentId := agentInfo.Id
		parentId := agentInfo.AgentId
		parentAccount := ""
		if info, ok := userMap[parentId]; ok {
			parentAccount = info.Account
		}

		rebateModel := userGroup.AgentCommissionRebateProductTotal{
			CommissionUniqueKey:                  idMaker.GenerateOrderId(l.agentCommissionData.company.Id, idMaker.AgentCommission, utils.GetUUID()),
			Currency:                             l.agentCommissionData.company.DefaultCurrency,
			CompanyId:                            agentInfo.CompanyId,
			ParentId:                             parentId,
			AgentId:                              agentId,
			AgentLevel:                           agentInfo.AgentLevel,
			Agents:                               agentInfo.Agents,
			CommissionDate:                       l.agentCommissionData.commissionDateMilli,
			DirectMemberTotalProfit:              decimal.Zero.String(),
			DirectMemberRebate:                   decimal.Zero.String(),
			PromotionAllowance:                   decimal.Zero.String(),
			ActiveMemberNumber:                   0,
			NegativeCommissionAccumulationAmount: decimal.Zero.String(),
			AgentCommissionPercent:               decimal.Zero.Truncate(8).String(),
			EffectiveProfit:                      decimal.Zero.String(),
			CommissionAmount:                     decimal.Zero.String(),
			ExtraCommissionAmount:                decimal.Zero.String(),
			TotalCommissionAmount:                decimal.Zero.String(),
			SettleStatus:                         userGroup.AgentCommissionStatus_Settling,
			AccumulationProfit:                   decimal.Zero.String(),
			AgentAccount:                         agentInfo.Account,
			ParentAgentAccount:                   parentAccount,
		}
		details, ok := l.agentCommissionData.detailsMap[agentId]
		if !ok || len(details) == 0 { // 生成对应的零值数据
			logx.WithContext(l.ctx).Infof("generateRebateModel zero model: %v", agentId)
			rebateModels = append(rebateModels, &rebateModel)
			continue
		}

		var (
			directMemberTotalProfit              decimal.Decimal // 直属会员总盈亏
			directMemberRebate                   decimal.Decimal // 直属会员退水
			promotionAllowance                   decimal.Decimal // 活动金
			activeMemberNumber                   int32           // 活跃人数
			negativeCommissionAccumulationAmount decimal.Decimal // 负佣金累计值
			agentCommissionPercent               string          // 代理佣金百分比
			effectiveProfit                      decimal.Decimal // 有效盈亏
			commissionAmount                     decimal.Decimal // 佣金
			accumulationProfit                   decimal.Decimal // 累计利润
			status                               = userGroup.AgentCommissionStatus_Init
		)

		for _, detail := range details {
			var (
				directMemberTotalProfitDetail = decimal.Zero
				directMemberRebateDetail      = decimal.Zero
				promotionAllowanceDetail      = decimal.Zero
			)
			if detail.DirectMemberTotalProfit != "" {
				directMemberTotalProfitDetail, _ = decimal.NewFromString(detail.DirectMemberTotalProfit)
			}
			if detail.DirectMemberRebate != "" {
				directMemberRebateDetail, _ = decimal.NewFromString(detail.DirectMemberRebate)
			}
			if detail.PromotionAllowance != "" {
				promotionAllowanceDetail, _ = decimal.NewFromString(detail.PromotionAllowance)
			}
			if detail.Currency == l.agentCommissionData.company.DefaultCurrency {
				directMemberTotalProfit = directMemberTotalProfit.Add(directMemberTotalProfitDetail)
				directMemberRebate = directMemberRebate.Add(directMemberRebateDetail)
				promotionAllowance = promotionAllowance.Add(promotionAllowanceDetail)
			} else {
				// 根据汇率计算总盈亏、退水、活动金
				key := getExchangeKey(detail.Currency, l.agentCommissionData.company.DefaultCurrency)
				exchageRateObj, ok2 := exchageRatesMap[key]
				if !ok2 {
					logx.WithContext(l.ctx).Errorf("generateRebateModel unknown currency: %s", detail.Currency)
					// 该数据不可被结算
					status = userGroup.AgentCommissionStatus_GetExchageRateErr
					continue
				}
				exchangeRate := decimal.NewFromInt(1)
				if exchageRateObj != nil && exchageRateObj.ExchangeRate != "" {
					exchangeRate, _ = decimal.NewFromString(exchageRateObj.ExchangeRate)
				}
				directMemberTotalProfit = directMemberTotalProfit.Add(directMemberTotalProfitDetail.Mul(exchangeRate))
				directMemberRebate = directMemberRebate.Add(directMemberRebateDetail.Mul(exchangeRate))
				promotionAllowance = promotionAllowance.Add(promotionAllowanceDetail.Mul(exchangeRate))
			}
		}

		// 计算活跃人数
		// 现金需计算活跃用户
		// 信用无需计算活跃用户
		if companyMode != int32(users.CompanyMode_Credit) {
			startTime := l.agentCommissionData.commissionDateMilli
			endTime := getLastNmonthCommissionDate(l.agentCommissionData.commissionDateMilli, 1) - 1
			activeNumResp, activeNumberSetting, err := l.getAgentActiveDirectlyMemberNum(l.ctx, l.agentCommissionData.company.Id, agentId, startTime, endTime, l.agentCommissionData.company.DefaultCurrency, l.agentCommissionData.exchangeRates)
			if err != nil {
				logx.WithContext(l.ctx).Errorf("generateRebateModel get active directly member num error,"+
					" err: %v, companyId: %v, agentId: %v, startTima: %v, endTime: %v", err, l.agentCommissionData.company.Id, agentId, startTime, endTime)
				status = userGroup.AgentCommissionStatus_CalculateActiveNumberErr
			}
			activeMemberNumber = int32(activeNumResp)
			activeNumberSettingMap[l.agentCommissionData.company.Id] = activeNumberSetting
		}

		// 计算有效盈亏
		// 当月有效盈亏 = 直属会员总盈亏（月）+（直属会员退水+ 活动金 + vip会员佣金）
		// 当前版本 vip会员佣金 = 0
		effectiveProfit = calculateEffectiveProfit(directMemberTotalProfit, directMemberRebate,
			promotionAllowance, decimal.Zero)

		// 计算负佣金累计值
		// 默认累计前两个月
		accumulationMonths := base.DefaultAccumulationMonths
		if l.svcCtx.Config.CronjobInterval.CommissionAccumulationMonths != 0 {
			accumulationMonths = l.svcCtx.Config.CronjobInterval.CommissionAccumulationMonths
		}

		// 获取当前代理前两个月的有效盈亏
		startTimestampMilli := getLastNmonthCommissionDate(l.agentCommissionData.commissionDateMilli, -accumulationMonths)
		endTimestampMilli := l.agentCommissionData.commissionDateMilli - 1
		lastNMonthRebatesResp, err := l.svcCtx.RpcCli.AgentCommissionRpcClient().ListAgentCommissionRebateCompanyReport(l.ctx,
			&userGroup.ListAgentCommissionRebateCompanyReportRequest{
				StartTimestampMilli:      startTimestampMilli,
				EndTimestampMilli:        endTimestampMilli,
				Currency:                 l.agentCommissionData.company.DefaultCurrency, // 使用公司默认币种查询
				UpperAgentId:             0,
				AgentId:                  agentId,
				MinTotalCommissionAmount: "",
				CompanyId:                l.agentCommissionData.company.Id,
				Pagination: &userGroup.Pagination{
					Page:     1,
					PageSize: 100,
				},
			})
		if err != nil {
			logx.WithContext(l.ctx).WithContext(l.ctx).Errorf("generateRebateModel ListAgentCommissionRebateCompanyReport rpc error, err: %v,"+
				" agentId: %v, startTimestampMilli: %v, endTimestampMilli: %v", err, agentId, startTimestampMilli, endTimestampMilli)
			status = userGroup.AgentCommissionStatus_CalculateNegativeCommissionAccumulationAmountErr
		}
		if lastNMonthRebatesResp.BaseResp.Code != svcErr.Success {
			logx.WithContext(l.ctx).Errorf("generateRebateModel ListAgentCommissionRebateCompanyReport rpc code error, BaseResp: %+v,"+
				" agentId: %v, startTimestampMilli: %v, endTimestampMilli: %v", lastNMonthRebatesResp.BaseResp,
				agentId, startTimestampMilli, endTimestampMilli)
			status = userGroup.AgentCommissionStatus_CalculateNegativeCommissionAccumulationAmountErr
		}
		if len(lastNMonthRebatesResp.Items) > accumulationMonths {
			logx.WithContext(l.ctx).Errorf("generateRebateModel fail to list last n month rebates, err: %v, agentId: %v", err, agentId)
			status = userGroup.AgentCommissionStatus_CalculateNegativeCommissionAccumulationAmountErr
		}
		negativeCommissionAccumulationAmount = l.calculateNegativeCommissionAccumulationAmount(lastNMonthRebatesResp.Items)

		// 计算累计利润-当月
		// 累计利润 = 当月有效盈亏 + 当月负佣金累计值
		accumulationProfit = calculateAccumulationProfit(effectiveProfit, negativeCommissionAccumulationAmount)

		// 计算佣金
		// 佣金 = 累计利润 * 佣金百分比
		// 需校验币种是否一致
		rebateSetting := &userGroup.AgentCommissionRebateSetting{}
		commissionAmount, rebateSetting, err = l.calculateCommission(effectiveProfit, accumulationProfit, directMemberTotalProfit, activeMemberNumber,
			l.agentCommissionData.rebateSettings, l.agentCommissionData.exchangeRates, l.agentCommissionData.company.DefaultCurrency, companyMode)
		if err != nil {
			logx.WithContext(l.ctx).Errorf("generateRebateModel failed to calculate commission rebate rebateSettings: %+v, exchangeRates: %+v, "+
				"err: %v", l.agentCommissionData.rebateSettings, l.agentCommissionData.exchangeRates, err)
			status = userGroup.AgentCommissionStatus_CalculateCommissionErr
		}
		logx.WithContext(l.ctx).Infof("generateRebateModel commissionAmount: %v, rebateSetting: %v", commissionAmount, rebateSetting)

		// 代理返佣百分比
		if rebateSetting != nil {
			agentCommissionPercent = rebateSetting.AgentCommissionPercent
		}

		// 生成汇率、币种、返佣配置快照信息
		// 汇率、额外佣金配置暂定为空，后面处理
		//snap := generateSnap(exchangeRates, rebateSettings, extraCommissionSettings)

		if status == userGroup.AgentCommissionStatus_Init {
			rebateModel.DirectMemberTotalProfit = directMemberTotalProfit.String()
			rebateModel.DirectMemberRebate = directMemberRebate.String()
			rebateModel.PromotionAllowance = promotionAllowance.String()
			rebateModel.ActiveMemberNumber = activeMemberNumber
			rebateModel.NegativeCommissionAccumulationAmount = negativeCommissionAccumulationAmount.String()
			rebateModel.AgentCommissionPercent = agentCommissionPercent
			rebateModel.EffectiveProfit = effectiveProfit.String()
			rebateModel.CommissionAmount = commissionAmount.String()
			rebateModel.SettleStatus = userGroup.AgentCommissionStatus_Settling
			rebateModel.TotalCommissionAmount = commissionAmount.String() // 总佣金 = 佣金 + 额外佣金 ， 此处先计算佣金
			rebateModel.AccumulationProfit = accumulationProfit.String()
		} else {
			rebateModel.SettleStatus = status // 数据异常无法处理
		}
		if status > userGroup.AgentCommissionStatus_Settled {
			return GenerateRebateModelResp{}, fmt.Errorf("invalid settle status: %s", status.String())
		}

		rebateModels = append(rebateModels, &rebateModel)
	}

	return GenerateRebateModelResp{
		AgentCommissionRebateProductTotals: rebateModels,
		UserMap:                            userMap,
		ActiveNumberSetting:                activeNumberSettingMap,
	}, nil
}
