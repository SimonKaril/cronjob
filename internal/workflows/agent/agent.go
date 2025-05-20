package agent

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"git.168tzi.com/cash/common/protocol/cashFlow"
	"git.168tzi.com/cash/common/protocol/currency"
	"git.168tzi.com/cash/common/protocol/games"
	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/common/trace"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"github.com/samber/lo"
	"github.com/shopspring/decimal"
	"github.com/zeromicro/go-zero/core/logx"
)

const (
	AgentCommissionRebateWorkflowQueue = "agent-commission-rebate-workflows-queue"
)

type agentLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

type DepositInfo struct {
	UserId   int64
	Currency string
	Amount   string
}

func NewAgentCommission(svcCtx *svc.ServiceContext) *agentLogic {
	return &agentLogic{
		ctx:    trace.RecreateTraceContext(context.Background(), trace.Params{}),
		svcCtx: svcCtx,
	}
}

func (l *agentLogic) getCurrencies(companyId, startTime, endTime int64) []string {
	cmpResp, err := l.svcCtx.RpcCli.UserRpcClient().GetUserInfoByUserId(l.ctx,
		&users.GetUserInfoByUserIdRequest{
			UserId: companyId,
		})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("getCurrencies GetUserInfoByUserId error: %s, userId: %v", err.Error(), companyId)
		return nil
	}
	if cmpResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("getCurrencies code users GetUserInfoByUserId rpc error, baseresp: %+v", cmpResp.BaseResp)
		return nil
	}
	depositOrderCurrenciesResp, err := l.svcCtx.RpcCli.CashFlowRpcClient().GetCompanyDepositOrderCurrencies(l.ctx,
		&cashFlow.GetCompanyDepositOrderCurrenciesRequest{
			CompanyId: companyId,
			StartTime: startTime,
			EndTime:   endTime})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("getCurrencies GetUserInfoByUserId error: %s, userId: %v", err.Error(), companyId)
		return nil
	}
	if depositOrderCurrenciesResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("getCurrencies code cashflow depositOrderCurrenciesResp rpc error, baseresp: %+v", depositOrderCurrenciesResp.BaseResp)
		return nil
	}
	cmpBetCurrenciesResp, err := l.svcCtx.RpcCli.GamesRpcClient().GetCompanyUserBetUsedCurrencies(l.ctx,
		&games.GetCompanyUserBetUsedCurrenciesRequest{
			CompanyIds: []int64{companyId},
			StartTime:  startTime,
			EndTime:    endTime})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("getCurrencies GetCompanyUserBetUsedCurrencies error: %s, userId: %v", err.Error(), companyId)
		return nil
	}
	if cmpBetCurrenciesResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("getCurrencies code games GetCompanyUserBetUsedCurrencies rpc error, baseresp: %+v", cmpBetCurrenciesResp.BaseResp)
		return nil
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

	return lo.Uniq(currencies)
}

// 报表推送明细按照agentId分组
func (l *agentLogic) groupByAgentId(details []*userGroup.ListAgentCommissionReportPushInfoItem) (map[int64][]*userGroup.ListAgentCommissionReportPushInfoItem, []int64) {
	if len(details) == 0 {
		return nil, nil
	}

	m := make(map[int64][]*userGroup.ListAgentCommissionReportPushInfoItem)
	agentIds := make([]int64, 0, len(details))
	for idx, detail := range details {
		if detail == nil {
			continue
		}
		agentId := detail.AgentId
		detailsVal, ok := m[agentId]
		if !ok {
			m[agentId] = []*userGroup.ListAgentCommissionReportPushInfoItem{details[idx]}
		} else {
			detailsVal = append(detailsVal, details[idx])
			m[agentId] = detailsVal
		}
		agentIds = append(agentIds, agentId)
	}

	return m, lo.Uniq(agentIds)
}

// 获取指定时间段汇率
func (l *agentLogic) getExchengeRates(companyId, endTimestampMilli int64) ([]*userGroup.ExchageRate, error) {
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
func (l *agentLogic) getUserInfosByCompanyId(companyId int64) (map[int64][]*users.User, error) {
	allAgentResp, err := l.svcCtx.RpcCli.UserRpcClient().ListAllAgent(l.ctx,
		&users.ListAllAgentRequest{
			CompanyId: companyId,
		})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("getUserInfosByCompanyId fail to list all agents by companyId, "+
			"error: %v, companyId: %v", err, companyId)
		return nil, err
	}
	if allAgentResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("getUserInfosByCompanyId code baseResp: %+v", allAgentResp.BaseResp)
		return nil, errors.New(err.Error())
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
		return nil, errors.New(err.Error())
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

// 校验返佣信息是否已全部推送
func (l *agentLogic) checkCommissionDetails(currencys []string, commissionDate time.Time,
	detailsMap map[int64][]*userGroup.ListAgentCommissionReportPushInfoItem, agents []*users.User) ([]games.SumValidBetAmountInfo, []DepositInfo, error) {
	if len(currencys) == 0 || len(detailsMap) == 0 {
		return nil, nil, nil
	}
	// 校验是否已推送所有数据
	var (
		betUserList             = []*games.BetUserList{}
		sumAmountForDepositList = []*cashFlow.SumAmountForDepositParam{}
		startTimestampMilli     = commissionDate.UnixMilli()
		endTimestampMilli       = commissionDate.AddDate(0, 1, 0).UnixMilli()
	)
	for _, agentInfo := range agents {
		if agentInfo == nil {
			continue
		}
		diffCurrencys := []string{}
		detailsVal, ok := detailsMap[agentInfo.Id]
		if !ok {
			diffCurrencys = currencys
		} else {
			currencysRoprt := []string{}
			for _, detail := range detailsVal {
				currencysRoprt = append(currencysRoprt, detail.Currency)
			}
			currencysRoprt = lo.Uniq(currencysRoprt)
			diffCurrencys, _ = lo.Difference(currencys, currencysRoprt)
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
			return nil, nil, err
		}
		if sumValidBetAmountResp == nil {
			return nil, nil, errors.New("checkCommissionDetails response nil error")
		}
		if sumValidBetAmountResp.BaseResp.Code != svcErr.Success {
			logx.WithContext(l.ctx).Errorf("checkCommissionDetails code error in sum valid bet amount from games, code: %v,"+
				" betUserList: %+v", sumValidBetAmountResp.BaseResp.Code, betUserList)
			return nil, nil, errors.New(sumValidBetAmountResp.BaseResp.Message)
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
					return nil, nil, err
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
			return nil, nil, err
		}
		if cashFLowResp.BaseResp.Code != svcErr.Success {
			logx.WithContext(l.ctx).Errorf("checkCommissionDetails code error in get deposit info from cashFlow, code: %v,"+
				" sumAmountForDepositList: %+v", cashFLowResp.BaseResp.Code, sumAmountForDepositList)
			return nil, nil, errors.New(cashFLowResp.BaseResp.Message)
		}
		if len(cashFLowResp.List) == 0 {
			return userBetInfo, nil, nil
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
					return nil, nil, err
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

	return userBetInfo, depositInfos, nil
}

// 计算额外佣金
func (l *agentLogic) calculateExtraCommission(rebates []*userGroup.AgentCommissionRebateProductTotal,
	settings []*userGroup.AgentLevelsCommissionRebateSetting, userMap map[int64]*users.User,
	exchageRates []*userGroup.ExchageRate) ([]*userGroup.AgentCommissionRebateProductTotal, []*userGroup.ExtraCommissionDetail, error) {

	if len(rebates) == 0 || len(settings) == 0 {
		return rebates, nil, nil
	}

	// key: 卖出币种-买入币种
	exchageRatesMap := make(map[string]*userGroup.ExchageRate, len(exchageRates))
	for idx, exchageRate := range exchageRates {
		key := getExchangeKey(exchageRate.CurrencySell, exchageRate.CurrencyBuy)
		exchageRatesMap[key] = exchageRates[idx]
	}

	sort.Slice(settings, func(i, j int) bool {
		return settings[i].NextAgentLevel < settings[j].NextAgentLevel
	})

	var (
		rebatesMap          = make(map[int64]*userGroup.AgentCommissionRebateProductTotal)
		extraCommissionList = make([]*userGroup.ExtraCommissionDetail, 0)
	)
	for idx, rebate := range rebates {
		rebatesMap[rebate.AgentId] = rebates[idx]
	}
	for _, rebate := range rebates {
		var (
			agentId    = rebate.AgentId
			agents     = rebate.Agents
			agentLevel = rebate.AgentLevel
		)
		if len(agents) == 2 {
			logx.WithContext(l.ctx).Infof("calculateExtraCommission don't need to calculate extra commission, rebate: %+v", rebate)
			continue
		}

		for idx, upperAgentID := range agents {
			if idx < 2 {
				// 代理层级里前三位分别为超管、公司主账号、一级代理主账号，无需处理
				// 当前代理id无需处理
				continue
			}
			lowerRebate, ok := rebatesMap[agentId]
			if !ok {
				continue
			}

			var (
				upperAgentLevel int32
				upperAgents            = []int64{}
				upperAccount    string = ""
				nextLevel       int    = 0
			)
			upperUser, ok := userMap[upperAgentID]
			if ok {
				upperAgentLevel = upperUser.AgentLevel
				upperAgents = upperUser.Agents
				upperAccount = upperUser.Account
			}
			nextLevel = int(agentLevel - upperUser.AgentLevel)

			var (
				extraCommissionPrecent = decimal.Zero
				err                    error
				setting                = &userGroup.AgentLevelsCommissionRebateSetting{}
			)
			// 获取对应的额外佣金配置
			if nextLevel <= len(settings) {
				setting = settings[nextLevel-1]
			}
			if setting.ExtraCommissionPercent != "" {
				extraCommissionPrecent, err = decimal.NewFromString(setting.ExtraCommissionPercent)
				if err != nil {
					logx.WithContext(l.ctx).Errorf("calculateExtraCommission parse ")
					return nil, nil, err
				}
			}
			if extraCommissionPrecent.LessThanOrEqual(decimal.Zero) {
				continue
			}
			// 下级代理佣金
			// 需考虑汇率问题
			var lowerCommissionAmount = decimal.Zero
			if lowerRebate.CommissionAmount != "" {
				lowerCommissionAmount, err = decimal.NewFromString(lowerRebate.CommissionAmount)
				if err != nil {
					return nil, nil, err
				}
			}
			lowerAgentCommission := lowerCommissionAmount.Mul(extraCommissionPrecent).Div(decimal.NewFromInt(100))
			if lowerRebate.Currency != setting.Currency {
				// 获取汇率
				key := getExchangeKey(setting.Currency, lowerRebate.Currency)
				exchageRateInfo, ok := exchageRatesMap[key]
				if !ok {
					logx.WithContext(l.ctx).Errorf("calculateExtraCommission fail to get exchange rate,"+
						" setting.Currency: %v,lowerRebate.Currency: %v", setting.Currency, lowerRebate.Currency)
					return rebates, extraCommissionList, errors.New("not found exchange rate")
				}
				var exchangeRate = decimal.NewFromInt(1)
				if exchageRateInfo.ExchangeRate != "" {
					exchangeRate, err = decimal.NewFromString(exchageRateInfo.ExchangeRate)
					if err != nil {
						return nil, nil, err
					}
				}
				lowerAgentCommission = lowerAgentCommission.Mul(exchangeRate)
			}
			if lowerAgentCommission.LessThan(decimal.Zero) {
				lowerAgentCommission = decimal.Zero
			}

			// 生成佣金明细
			extraCommission := userGroup.ExtraCommissionDetail{
				CommissionUniqueKey:        rebate.CommissionUniqueKey,
				Currency:                   rebate.Currency,
				CompanyId:                  rebate.CompanyId,
				AgentId:                    upperAgentID,
				AgentLevel:                 upperAgentLevel,
				NextLevel:                  int32(nextLevel),
				LowerAgentId:               agentId,
				Agents:                     upperAgents,
				CommissionDate:             rebate.CommissionDate,
				ExtraCommissionPercent:     setting.ExtraCommissionPercent,
				LowerAgentCommissionAmount: lowerRebate.CommissionAmount,
				ExtraCommissionAmount:      lowerAgentCommission.String(),
				CreateTime:                 rebate.CreateTime,
				UpdateTime:                 rebate.UpdateTime,
				CreateBy:                   rebate.CreateBy,
				UpdateBy:                   rebate.UpdateBy,
				AgentAccount:               upperAccount,
				LowerAgentAccount:          rebate.AgentAccount,
			}

			nextLevel = nextLevel + 1
			extraCommissionList = append(extraCommissionList, &extraCommission)

			// 更新对应上级代理的佣金和额外佣金
			upperRebate, ok := rebatesMap[upperAgentID]
			if !ok {
				logx.WithContext(l.ctx).Errorf("fail to calculate extra commission, upperAgentID: %v, "+
					"rebate: %+v", upperAgentID, rebate)
				continue
			}
			var (
				upperExtraCommissionAmount = decimal.Zero
				upperTotalCommissionAmount = decimal.Zero
			)
			if upperRebate.ExtraCommissionAmount != "" {
				upperExtraCommissionAmount, err = decimal.NewFromString(upperRebate.ExtraCommissionAmount)
				if err != nil {
					return nil, nil, err
				}
			}
			if upperRebate.TotalCommissionAmount != "" {
				upperTotalCommissionAmount, err = decimal.NewFromString(upperRebate.TotalCommissionAmount)
				if err != nil {
					return nil, nil, err
				}
			}
			upperRebate.ExtraCommissionAmount = upperExtraCommissionAmount.Add(lowerAgentCommission).String()
			upperRebate.TotalCommissionAmount = upperTotalCommissionAmount.Add(lowerAgentCommission).String()
			rebatesMap[upperAgentID] = upperRebate
		}
	}

	rebatesWithExtraCommission := make([]*userGroup.AgentCommissionRebateProductTotal, 0, len(rebatesMap))
	for _, rebateVal := range rebatesMap {
		rebatesWithExtraCommission = append(rebatesWithExtraCommission, rebateVal)
	}

	return rebatesWithExtraCommission, extraCommissionList, nil
}

// 当月有效盈亏 = 直属会员总盈亏（月）-（直属会员退水+ 活动金 + vip会员佣金）
// 负佣金累计值 = 前两个月的有效盈亏
// 累计利润 = 当月有效盈亏 + 当月负佣金累计值
// 佣金 = 累计利润 * 佣金百分比

// 计算负佣金累计值
// 负佣金累计值 = 前N个月的有效盈亏，佣金派发后自动清零， 默认为前两个月
func (l *agentLogic) calculateNegativeCommissionAccumulationAmount(lastMonthRebates []*userGroup.ListAgentCommissionRebateCompanyReportItem) decimal.Decimal {
	// 负佣金累计值 = 前N个月的有效盈亏，佣金派发后自动清零, 默认为前两个月
	// 佣金日期由大到小排序
	negativeCommissionAccumulationAmount := decimal.Zero
	if len(lastMonthRebates) == 0 {
		return negativeCommissionAccumulationAmount
	}
	sort.Slice(lastMonthRebates, func(i, j int) bool {
		return lastMonthRebates[i].CommissionDate > lastMonthRebates[j].CommissionDate
	})

	logx.WithContext(l.ctx).Infof("calculateNegativeCommissionAccumulationAmount lastMonthRebates: %+v", lastMonthRebates)

	for _, lastMonthRebate := range lastMonthRebates {
		var (
			commissionAmount = decimal.Zero
			effectiveProfit  = decimal.Zero
		)
		if lastMonthRebate.CommissionAmount != "" {
			commissionAmount, _ = decimal.NewFromString(lastMonthRebate.CommissionAmount)
		}
		if lastMonthRebate.EffectiveProfit != "" {
			effectiveProfit, _ = decimal.NewFromString(lastMonthRebate.EffectiveProfit)
		}
		if commissionAmount.GreaterThan(decimal.Zero) {
			return negativeCommissionAccumulationAmount
		}
		negativeCommissionAccumulationAmount = negativeCommissionAccumulationAmount.Add(effectiveProfit)
	}

	return negativeCommissionAccumulationAmount
}

// 计算佣金
// 佣金 = 累计利润 * 佣金百分比
func (l *agentLogic) calculateCommission(effectiveProfit, accumulationProfit decimal.Decimal, activeUserNumber int32,
	commissionSettings []*userGroup.AgentCommissionRebateSetting, exchangeRates []*userGroup.ExchageRate, defaultCurrency string, companyMode int32) (decimal.Decimal,
	*userGroup.AgentCommissionRebateSetting, error) {
	if accumulationProfit.Equal(decimal.Zero) || len(commissionSettings) == 0 {
		logx.WithContext(l.ctx).Errorf("calculateCommission error, accumulationProfit: %v, commissionSettings: %v", accumulationProfit.String(), commissionSettings)
		return decimal.Zero, nil, nil
	}

	// 1.累计利润或有效盈亏或直属会员总盈亏小于0时佣金为零
	if accumulationProfit.LessThanOrEqual(decimal.Zero) || effectiveProfit.LessThanOrEqual(decimal.Zero) {
		logx.WithContext(l.ctx).Errorf("calculateCommissiona ccumulationProfit error: accumulationProfit: %v "+
			"effectiveProfit: %v", accumulationProfit, effectiveProfit)
		return decimal.Zero, nil, nil
	}

	// 汇率换算
	for idx, setting := range commissionSettings {
		if setting.Currency != defaultCurrency {
			isExist := false
			for _, rate := range exchangeRates {
				var (
					totalProfit  = decimal.Zero
					err          error
					exchangeRate = decimal.NewFromInt(1)
				)
				if setting.TotalProfit != "" {
					totalProfit, err = decimal.NewFromString(setting.TotalProfit)
					if err != nil {
						logx.WithContext(l.ctx).Errorf("calculateCommissiona parse TotalProfit error,  "+
							"setting: %+v , err : %v", setting, err)
						return decimal.Zero, nil, err
					}
				}
				if rate.ExchangeRate != "" {
					exchangeRate, err = decimal.NewFromString(rate.ExchangeRate)
					if err != nil {
						logx.WithContext(l.ctx).Errorf("calculateCommissiona parse ExchangeRate error,  "+
							"rate: %+v , err : %v", rate, err)
						return decimal.Zero, nil, err
					}
				}
				if rate.CurrencySell == setting.Currency && rate.CurrencyBuy == defaultCurrency {
					commissionSettings[idx].TotalProfit = totalProfit.Mul(exchangeRate).String()
					isExist = true
					break
				}
			}
			if !isExist {
				logx.WithContext(l.ctx).Errorf("calculateCommissiona currency not exist,defaultCurrency: %v, "+
					"exchangeRates: %+v", defaultCurrency, exchangeRates)
				return decimal.NewFromInt(0), nil, errors.New(fmt.Sprintf("exchange rate does not exist, "+
					"defaultCurrency: %v, setting.Currency: %v", defaultCurrency, setting.Currency))
			}
		}
	}

	// 佣金 = 累计利润 * 佣金百分比
	sort.Slice(commissionSettings, func(i, j int) bool {
		var (
			totalProfit1 = decimal.Zero
			totalProfit2 = decimal.Zero
		)
		if commissionSettings[i].TotalProfit != "" {
			totalProfit1, _ = decimal.NewFromString(commissionSettings[i].TotalProfit)
		}
		if commissionSettings[j].TotalProfit != "" {
			totalProfit2, _ = decimal.NewFromString(commissionSettings[j].TotalProfit)
		}
		if totalProfit1.LessThan(totalProfit2) {
			return true
		}
		return commissionSettings[i].MinActiveUserNumber < (commissionSettings[j].MinActiveUserNumber)
	})
	rebateSettingList := []userGroup.AgentCommissionRebateSetting{}
	for idx, setting := range commissionSettings {
		var (
			err                error
			totalProfitSetting = decimal.Zero
		)
		if setting.TotalProfit != "" {
			totalProfitSetting, err = decimal.NewFromString(setting.TotalProfit)
			if err != nil {
				return decimal.Zero, nil, err
			}
		}
		if effectiveProfit.LessThan(totalProfitSetting) && idx == 0 {
			// 有效盈亏小于最低总盈利要求时，佣金为0
			logx.WithContext(l.ctx).Errorf("calculateCommissiona effectiveProfit less than totalProfitSetting, "+
				"effectiveProfit: %v, commissionSettings: %+v", effectiveProfit.String(), commissionSettings)
			return decimal.NewFromInt(0), nil, nil
		}

		// 有效盈亏、活跃人数需满足对应的派发佣金条件
		if effectiveProfit.GreaterThan(totalProfitSetting) {
			if companyMode == int32(users.CompanyMode_Credit) {
				rebateSettingList = append(rebateSettingList, userGroup.AgentCommissionRebateSetting{
					Id:                     setting.Id,
					Currency:               setting.Currency,
					TotalProfit:            setting.TotalProfit,
					MinActiveUserNumber:    0,
					AgentCommissionPercent: setting.AgentCommissionPercent,
					CompanyId:              setting.CompanyId,
					CreateBy:               setting.CreateBy,
					CreateTime:             setting.CreateTime,
					UpdateBy:               setting.UpdateBy,
					UpdateTime:             setting.UpdateTime,
				})
			} else {
				if activeUserNumber > setting.MinActiveUserNumber {
					rebateSettingList = append(rebateSettingList, userGroup.AgentCommissionRebateSetting{
						Id:                     setting.Id,
						Currency:               setting.Currency,
						TotalProfit:            setting.TotalProfit,
						MinActiveUserNumber:    setting.MinActiveUserNumber,
						AgentCommissionPercent: setting.AgentCommissionPercent,
						CompanyId:              setting.CompanyId,
						CreateBy:               setting.CreateBy,
						CreateTime:             setting.CreateTime,
						UpdateBy:               setting.UpdateBy,
						UpdateTime:             setting.UpdateTime,
					})
				}
			}
		}
	}

	if len(rebateSettingList) == 0 {
		logx.WithContext(l.ctx).Infof("calculateCommissiona no configuration that meets the conditions, "+
			"companyId: %v, companyMode: %v", commissionSettings[0].CompanyId, companyMode)
		return decimal.Zero, nil, nil
	}
	sort.Slice(rebateSettingList, func(i, j int) bool {
		perCentI, _ := decimal.NewFromString(rebateSettingList[i].AgentCommissionPercent)
		perCentJ, _ := decimal.NewFromString(rebateSettingList[j].AgentCommissionPercent)
		return perCentI.GreaterThan(perCentJ)
	})

	logx.WithContext(l.ctx).Infof("calculateCommissiona configuration that meets the conditions, "+
		"rebateSettingList: %+v", rebateSettingList)

	var (
		rebateSetting          = rebateSettingList[0]
		agentCommissionPercent = decimal.Zero
		err                    error
	)
	if rebateSetting.AgentCommissionPercent != "" {
		agentCommissionPercent, err = decimal.NewFromString(rebateSetting.AgentCommissionPercent)
		if err != nil {
			logx.WithContext(l.ctx).Errorf("calculateCommissiona parse rebateSetting.AgentCommissionPercent error,"+
				"err: %v, AgentCommissionPercent: %v", err, rebateSetting.AgentCommissionPercent)
			return decimal.Zero, nil, err
		}
	}

	return accumulationProfit.Mul(agentCommissionPercent).Div(decimal.NewFromInt(100)),
		&rebateSetting, nil
}

func getExchangeKey(currencySell, currencyBuy string) string {
	// key: 卖出币种-买入币种
	return fmt.Sprintf("%s-%s", currencySell, currencyBuy)
}

func getLastNmonthCommissionDate(unixMilliTimestamp int64, month int) int64 {
	return time.UnixMilli(unixMilliTimestamp).AddDate(0, month, 0).UnixMilli()
}

// 有效盈亏
func calculateEffectiveProfit(directMemberTotalProfit, directMemberRebate,
	promotionAllowance, vipMemberCommission decimal.Decimal) decimal.Decimal {
	// 当月有效盈亏 = 直属会员总盈亏（月）-（直属会员退水+ 活动金 + vip会员佣金）
	effectiveProfit := directMemberTotalProfit.Sub(directMemberRebate).Sub(promotionAllowance).Sub(vipMemberCommission)
	return effectiveProfit
}

// 计算累计利润
func calculateAccumulationProfit(effectiveProfit, negativeCommissionAccumulationAmount decimal.Decimal) decimal.Decimal {
	// 累计利润 = 当月有效盈亏 + 当月负佣金累计值
	return effectiveProfit.Add(negativeCommissionAccumulationAmount)
}
