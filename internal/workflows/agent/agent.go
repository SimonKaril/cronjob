package agent

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"git.168tzi.com/cash/common/protocol/cashFlow"
	"git.168tzi.com/cash/common/protocol/games"
	"git.168tzi.com/cash/common/protocol/system"
	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/common/trace"
	"git.168tzi.com/cash/common/utils"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"github.com/samber/lo"
	"github.com/shopspring/decimal"
	"github.com/zeromicro/go-zero/core/logx"
)

const (
	AgentCommissionRebateWorkflowQueue = "agent-commission-rebate-workflows-queue"
)

type agentLogic struct {
	ctx                 context.Context
	svcCtx              *svc.ServiceContext
	agentCommissionData AgentCommissionData
}

// 由于temporal Workflow 和 Activity 的所有输入参数、返回值都会记录在Event History里，是History Size的主要来源。
// 重复传入大量很大的结构体会导致History Size暴增，而History Size超过50MB定时任务会直接终止。
// 因此这里将参数存入外部结构体给Workflow 和 Activity调用
// 这种做法只能在非并发的情况下使用
type AgentCommissionData struct {
	currencies          []string
	commissionDate      time.Time
	detailsMap          map[int64][]*userGroup.ListAgentCommissionReportPushInfoItem
	company             *users.User
	commissionDateMilli int64
	exchangeRates       []*userGroup.ExchageRate
	rebateSettings      []*userGroup.AgentCommissionRebateSetting
	settings            []*userGroup.AgentLevelsCommissionRebateSetting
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

func (l *agentLogic) newTraceCtx() {
	traceId := utils.GetUUID()
	l.ctx = trace.RecreateTraceContext(l.ctx, trace.Params{TraceID: traceId})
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
func (l *agentLogic) calculateCommission(effectiveProfit, accumulationProfit, directMemberTotalProfit decimal.Decimal, activeUserNumber int32,
	commissionSettings []*userGroup.AgentCommissionRebateSetting, exchangeRates []*userGroup.ExchageRate, defaultCurrency string, companyMode int32) (decimal.Decimal,
	*userGroup.AgentCommissionRebateSetting, error) {
	if accumulationProfit.Equal(decimal.Zero) || len(commissionSettings) == 0 {
		logx.WithContext(l.ctx).Errorf("calculateCommission error, accumulationProfit: %v, commissionSettings: %v", accumulationProfit.String(), commissionSettings)
		return decimal.Zero, nil, nil
	}

	// 累计利润或有效盈亏或直属会员总盈亏大于等于0时佣金为零
	if accumulationProfit.GreaterThanOrEqual(decimal.Zero) || directMemberTotalProfit.GreaterThanOrEqual(decimal.Zero) ||
		effectiveProfit.GreaterThanOrEqual(decimal.Zero) {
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
				return decimal.NewFromInt(0), nil, fmt.Errorf("exchange rate does not exist, "+
					"defaultCurrency: %v, setting.Currency: %v", defaultCurrency, setting.Currency)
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
		if effectiveProfit.Mul(decimal.NewFromInt(-1)).LessThan(totalProfitSetting) && idx == 0 {
			// 有效盈亏小于最低总盈利要求时，佣金为0
			logx.WithContext(l.ctx).Errorf("calculateCommissiona effectiveProfit less than totalProfitSetting, "+
				"effectiveProfit: %v, commissionSettings: %+v", effectiveProfit.String(), commissionSettings)
			return decimal.NewFromInt(0), nil, nil
		}

		// 有效盈亏、活跃人数需满足对应的派发佣金条件
		if effectiveProfit.Mul(decimal.NewFromInt(-1)).GreaterThan(totalProfitSetting) {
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

	return accumulationProfit.Mul(agentCommissionPercent).Mul(decimal.NewFromInt(-1)).Div(decimal.NewFromInt(100)),
		&rebateSetting, nil
}

// 获取代理的直属会员的活动人数
func (l *agentLogic) getAgentActiveDirectlyMemberNum(ctx context.Context, companyId, agentId, startTime, endTime int64,
	defaultCurrency string, exchangeRates []*userGroup.ExchageRate) (int64, *userGroup.ActiveNumberSetting, error) {
	if agentId <= 0 || startTime <= 0 || endTime <= 0 {
		logx.WithContext(ctx).Errorf("getAgentActiveDirectlyMemberNum param, agentId:%d,startTime:%d,endTime:%d", agentId, startTime, endTime)
		return 0, nil, errors.New("param error")
	}

	//获取直属会员列表
	directlyMemberIdsResp, err := l.svcCtx.RpcCli.UserRpcClient().GetDirectlyMemberIds(ctx, &users.GetDirectlyMemberIdsRequest{
		UserId: agentId,
		Pagination: &users.Pagination{
			Page:     0,
			PageSize: 100000,
		},
	})
	if err != nil {
		logx.WithContext(ctx).Errorf("getAgentActiveDirectlyMemberNum err: %v", err)
		return 0, nil, err
	}
	if directlyMemberIdsResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(ctx).Errorf("getAgentActiveDirectlyMemberNum rpc resp err: %+v", directlyMemberIdsResp.BaseResp)
		return 0, nil, errors.New(directlyMemberIdsResp.BaseResp.Message)
	}

	if len(directlyMemberIdsResp.Ids) == 0 {
		return 0, nil, nil
	}

	logx.WithContext(ctx).Infof("getAgentActiveDirectlyMemberNum directlyMemberIdsResp ids:%v", directlyMemberIdsResp.Ids)

	// 顺序请求三个RPC
	usersDepositAmountResp, err := l.svcCtx.RpcCli.CashFlowRpcClient().GetUsersDepositAmount(ctx,
		&cashFlow.GetUsersDepositAmountRequest{
			Ids:       directlyMemberIdsResp.Ids,
			StartTime: startTime,
			EndTime:   endTime})
	if err != nil {
		logx.WithContext(ctx).Errorf("getAgentActiveDirectlyMemberNum GetUsersDepositAmount err: %v", err)
		return 0, nil, err
	}

	userIdsInSameTable := make([][]int64, 128)
	usersBetAmount := make(map[int64]*games.UserBetAmount, len(directlyMemberIdsResp.Ids))
	for _, id := range directlyMemberIdsResp.Ids {
		userIdsInSameTable[int(id)%128] = append(userIdsInSameTable[int(id)%128], id)
	}
	for _, ids := range userIdsInSameTable {
		if len(ids) == 0 {
			continue
		}
		usersBetAmountResp, err := l.svcCtx.RpcCli.GamesRpcClient().GetUsersBetAmount(ctx,
			&games.GetUsersBetAmountRequest{
				Ids:       ids,
				StartTime: startTime,
				EndTime:   endTime})
		if usersBetAmountResp.BaseResp.Code != svcErr.Success || err != nil {
			logx.WithContext(ctx).Errorf("getAgentActiveDirectlyMemberNum: games GetUsersBetAmount rpc err, err: %+v, resp:%+v", err, usersBetAmountResp.BaseResp)
			return 0, nil, errors.New(usersBetAmountResp.BaseResp.Message)
		}
		for userId, data := range usersBetAmountResp.Data {
			usersBetAmount[userId] = data
		}
	}

	getCompanyOtherInfoResp, err := l.svcCtx.RpcCli.SystemRpcClient().GetCompanyOtherInfo(ctx,
		&system.GetCompanyOtherInfoRequest{
			UserId:          companyId,
			DefaultCurrency: defaultCurrency})
	if err != nil {
		logx.WithContext(ctx).Errorf("getAgentActiveDirectlyMemberNum GetCompanyOtherInfo err: %v", err)
		return 0, nil, err
	}

	if usersDepositAmountResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(ctx).Errorf("getAgentActiveDirectlyMemberNum: user GetManualExchangeRateHistoryCombination rpc err, resp:%+v", usersDepositAmountResp.BaseResp)
		return 0, nil, errors.New(usersDepositAmountResp.BaseResp.Message)
	}

	if getCompanyOtherInfoResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(ctx).Errorf("getAgentActiveDirectlyMemberNum: system GetCompanyOtherInfo rpc err, resp:%+v", getCompanyOtherInfoResp.BaseResp)
		return 0, nil, errors.New(getCompanyOtherInfoResp.BaseResp.Message)
	}

	logx.WithContext(ctx).Infof("getAgentActiveDirectlyMemberNum usersDepositAmountResp:%+v", usersDepositAmountResp.Data)
	logx.WithContext(ctx).Infof("getAgentActiveDirectlyMemberNum usersBetAmountResp:%+v", usersBetAmount)
	logx.WithContext(ctx).Infof("getAgentActiveDirectlyMemberNum getCompanyOtherInfoResp:%+v", getCompanyOtherInfoResp.CompanyOtherInfo)

	activeMemberDepositThreshold, err := decimal.NewFromString(getCompanyOtherInfoResp.CompanyOtherInfo.ActiveMemberDepositThreshold)
	if err != nil {
		logx.WithContext(ctx).Errorf("getAgentActiveDirectlyMemberNum: system GetCompanyOtherInfo ActiveMemberDepositThreshold[%s] invalid", getCompanyOtherInfoResp.CompanyOtherInfo.ActiveMemberDepositThreshold)
		return 0, nil, errors.New("company ActiveMemberDepositThreshold setting invalid")
	}

	activeMemberBetThreshold, err := decimal.NewFromString(getCompanyOtherInfoResp.CompanyOtherInfo.ActiveMemberBetThreshold)
	if err != nil {
		logx.WithContext(ctx).Errorf("getAgentActiveDirectlyMemberNum: system GetCompanyOtherInfo ActiveMemberBetThreshold[%s] invalid", getCompanyOtherInfoResp.CompanyOtherInfo.ActiveMemberBetThreshold)
		return 0, nil, errors.New("company ActiveMemberBetThreshold setting invalid")
	}

	currencyExchangeCnyMap := make(map[string]decimal.Decimal)
	for _, v := range exchangeRates {
		rate, _ := decimal.NewFromString(v.ExchangeRate)
		currencyExchangeCnyMap[getExchangeKey(v.CurrencyBuy, v.CurrencySell)] = rate
	}

	userDepositActiveMap := make(map[int64]struct{})
	userDepositAmountMap := make(map[int64]decimal.Decimal)
	for userId, v := range usersDepositAmountResp.Data {
		userDepositAmountMap[userId] = decimal.Zero
		for depositCurrency, amountStr := range v.Amount {
			amount := decimal.Zero
			if amountStr != "" {
				amount, _ = decimal.NewFromString(amountStr)
			}
			//金额不为cny的，需要进行汇率转换
			if depositCurrency != defaultCurrency {
				if rate, ok := currencyExchangeCnyMap[getExchangeKey(depositCurrency, defaultCurrency)]; ok {
					amount = amount.Mul(rate)
				}
			}
			userDepositAmountMap[userId] = userDepositAmountMap[userId].Add(amount)
			if userDepositAmountMap[userId].GreaterThanOrEqual(activeMemberDepositThreshold) {
				userDepositActiveMap[userId] = struct{}{}
				break
			}
		}
	}

	activeNum := int64(0)
	userBetAmountMap := make(map[int64]decimal.Decimal)
	for userId, v := range usersBetAmount {
		//非充值活跃用户则不用计算下注情况
		if _, ok := userDepositActiveMap[userId]; !ok {
			continue
		}
		userBetAmountMap[userId] = decimal.Zero
		for betCurrency, amountStr := range v.Amount {
			amount := decimal.Zero
			if amountStr != "" {
				amount, _ = decimal.NewFromString(amountStr)
			}
			//金额不为默认币种的，需要进行汇率转换
			if betCurrency != defaultCurrency {
				if rate, ok := currencyExchangeCnyMap[getExchangeKey(betCurrency, defaultCurrency)]; ok {
					amount = amount.Mul(rate)
				}
			}
			userBetAmountMap[userId] = userBetAmountMap[userId].Add(amount)
			if userBetAmountMap[userId].GreaterThanOrEqual(activeMemberBetThreshold) {
				activeNum++
				break
			}
		}
	}

	return activeNum, &userGroup.ActiveNumberSetting{
		Currency:         defaultCurrency,
		DepositThreshold: activeMemberDepositThreshold.String(),
		BetThreshold:     activeMemberBetThreshold.String(),
	}, nil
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
	// 当月有效盈亏 = 直属会员总盈亏（月）+（直属会员退水+ 活动金 + vip会员佣金）
	effectiveProfit := directMemberTotalProfit.Add(directMemberRebate).Add(promotionAllowance).Add(vipMemberCommission)
	return effectiveProfit
}

// 计算累计利润
func calculateAccumulationProfit(effectiveProfit, negativeCommissionAccumulationAmount decimal.Decimal) decimal.Decimal {
	// 累计利润 = 当月有效盈亏 + 当月负佣金累计值
	return effectiveProfit.Add(negativeCommissionAccumulationAmount)
}
