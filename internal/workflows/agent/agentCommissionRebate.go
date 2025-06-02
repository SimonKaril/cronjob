package agent

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"git.168tzi.com/cash/common/idMaker"
	"git.168tzi.com/cash/common/protocol/cashFlow"
	"git.168tzi.com/cash/common/protocol/games"
	"git.168tzi.com/cash/common/protocol/system"
	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/common/utils"
	"git.168tzi.com/cash/cronjob/base"
	"git.168tzi.com/cash/cronjob/internal/workflows/temporal"
	"github.com/shopspring/decimal"
	"github.com/zeromicro/go-zero/core/logx"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
)

func (l *agentLogic) StartAgentCommissionRebateWorkflow(timezone string) error {
	id := fmt.Sprintf("%s-%s", AgentCommissionRebateWorkflowQueue, timezone)
	options := client.ScheduleOptions{
		ID: id,
		Spec: client.ScheduleSpec{
			CronExpressions: []string{l.svcCtx.Config.CronjobInterval.AgentCommissionInterval},
			TimeZoneName:    timezone,
		},
		Action: &client.ScheduleWorkflowAction{
			ID:        fmt.Sprintf("agent_commission_rebate_workflow_time_zone_%v", timezone),
			TaskQueue: AgentCommissionRebateWorkflowQueue,
			Workflow:  l.AgentCommissionRebate,
			Args:      []interface{}{timezone},
		},
	}
	schedule := l.svcCtx.TemporalCli.ScheduleClient().GetHandle(l.ctx, id)
	updateOptions := client.ScheduleUpdateOptions{
		DoUpdate: func(input client.ScheduleUpdateInput) (*client.ScheduleUpdate, error) {
			input.Description.Schedule.Spec = &options.Spec
			input.Description.Schedule.Action = options.Action
			return &client.ScheduleUpdate{
				Schedule: &input.Description.Schedule,
			}, nil
		},
	}
	if err := schedule.Update(l.ctx, updateOptions); err == nil {
		return nil
	}
	_, err := l.svcCtx.TemporalCli.ScheduleClient().Create(l.ctx, options)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("Unable to start VipLevelChangeWorkflow err(%+v)", err)
	}
	return err
}

func (l *agentLogic) AgentCommissionRebate(ctx workflow.Context, timezone string) error {
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())
	companyInfoList, err := l.svcCtx.RpcCli.UserRpcClient().GetCompanyList(l.ctx, &users.GetCompanyListRequest{})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("AgentCommissionRebateProductHandler GetCompanyList error: %s", err.Error())
		return err
	}
	if companyInfoList == nil || companyInfoList.BaseResp == nil ||
		companyInfoList.BaseResp.Code != svcErr.Success ||
		len(companyInfoList.ElementList) == 0 {
		return err
	}

	tz, err := time.LoadLocation(timezone)

	for _, companyInfo := range companyInfoList.ElementList {
		if companyInfo == nil || companyInfo.Company == nil ||
			companyInfo.Company.User == nil || companyInfo.Company.CompanyExtra == nil ||
			companyInfo.Company.CompanyExtra.Timezone != timezone {
			continue
		}
		companyId := companyInfo.Company.User.CompanyId
		companyMode := companyInfo.Company.User.CompanyMode
		defaultCurrency := companyInfo.Company.User.DefaultCurrency
		if err = l.AgentCommissionRebateProductHandler(ctx, tz, time.Now().In(tz), companyId, companyMode, defaultCurrency, nil); err != nil {
			logx.Errorf("agentCommissionRebateProductCron error, "+
				"err: %v, tz: %v, companyId: %v", err, tz.String(), companyId)
			return err
		}
	}
	return nil
}

func (l *agentLogic) AgentCommissionRebateProductHandler(ctx workflow.Context, tz *time.Location, commissionTime time.Time, companyId int64, companyMode int32, defaultCurrency string, agentLevelOnes []int64) error {
	logx.WithContext(l.ctx).Infof("AgentCommissionRebateProductHandler commissionTime: %v, tz: %v, companyId: %v,companyMode: %v, defaultCurrency: %v",
		commissionTime, tz.String(), companyId, companyMode, defaultCurrency)
	lasterMonthStr := commissionTime.AddDate(0, -1, 0).In(tz).Format(base.YearMonthFormat)
	commissionDate, err := time.ParseInLocation(base.YearMonthFormat, lasterMonthStr, tz)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("AgentCommissionRebateProductHandler commissionDate parse timezone error: %s", err.Error())
		return err
	}
	commissionDateMilli := commissionDate.In(tz).UnixMilli()
	logx.Infof("AgentCommissionRebateProductHandler commissionTime: %v, lasterMonthStr: %v, commissionDate: %v, tz: %v",
		commissionTime, lasterMonthStr, commissionDate, tz.String())

	endTimeStr := commissionTime.In(tz).Format(base.YearMonthFormat)
	endTime, err := time.ParseInLocation(base.YearMonthFormat, endTimeStr, tz)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("AgentCommissionRebateProductHandler endTime parse timezone error: %s", err.Error())
		return err
	}
	endTimestampMilli := endTime.UnixMilli() - 1

	// 1. 获取公司上个月所有币种
	currencys := l.getCurrencies(companyId, commissionDateMilli, endTimestampMilli)
	logx.WithContext(l.ctx).Infof("AgentCommissionRebateProductHandler currencys: %v", currencys)

	var (
		page                    int64 = 1
		pageSize                int64 = 1000
		details                       = []*userGroup.ListAgentCommissionReportPushInfoItem{}
		listAgentCommissionResp *userGroup.ListAgentCommissionReportPushInfoResponse
	)

	for ; ; page++ {
		err := workflow.ExecuteActivity(ctx, l.FetchAgentCommissionReportPushInfo, commissionDateMilli, page, pageSize, companyId).Get(ctx, &listAgentCommissionResp)
		if err != nil {
			return err
		}
		details = append(details, listAgentCommissionResp.Items...)
		if page*pageSize > listAgentCommissionResp.Pagination.Total {
			break
		}
	}

	if len(details) == 0 {
		logx.WithContext(l.ctx).Infof("AgentCommissionRebateProductHandler list agent commission report details is nil. "+
			"companyID: %d, commissionDate: %v, commissionDateMilli: %v", companyId, commissionDate, commissionDateMilli)
		return nil
	}
	detailsMap, _ := l.groupByAgentId(details)

	// 2. 获取公司上月汇率
	exchangeRates, err := l.getExchengeRates(companyId, endTimestampMilli)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("AgentCommissionRebateProductHandler fail to get exchengeRates, err: %v, "+
			"companyId: %v, endTimestampMilli: %v", err, companyId, endTimestampMilli)
		return err
	}

	if companyMode == int32(users.CompanyMode_Cash) && len(exchangeRates) == 0 {
		logx.WithContext(l.ctx).Errorf("AgentCommissionRebateProductHandler exchange rates is empty, "+
			"companyId: %v, endTimestampMilli: %v", companyId, endTimestampMilli)
		return fmt.Errorf("exchange rates not found, companyId: %v, endTimestampMilli: %v", companyId, endTimestampMilli)
	}

	// 信用公司只使用默认币种下注
	if companyMode == int32(users.CompanyMode_Credit) && len(exchangeRates) == 0 {
		exchangeRates = []*userGroup.ExchageRate{
			&userGroup.ExchageRate{
				CompanyId:    companyId,
				CurrencyBuy:  defaultCurrency,
				CurrencySell: defaultCurrency,
				ExchangeRate: decimal.NewFromInt(1).String(),
			},
		}
	}

	logx.WithContext(l.ctx).Infof("AgentCommissionRebateProductHandler exchangeRates: %+v", exchangeRates)

	// 获取该公司下所有分成模式为'返佣金'模式代理账号信息, 并按照总代分组
	agentLevelOneMap, err := l.getUserInfosByCompanyId(companyId)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("AgentCommissionRebateProductHandler get userInfosByCompanyId error: %s", err.Error())
		return err
	}

	// 删除非指定的一级代理
	if len(agentLevelOnes) > 0 {
		deleted := make([]int64, 0, len(agentLevelOneMap))
		for agentOneId, _ := range agentLevelOneMap {
			if ok := slices.Contains(agentLevelOnes, agentOneId); !ok {
				deleted = append(deleted, agentOneId)
			}
		}

		logx.WithContext(l.ctx).Errorf("AgentCommissionRebateProductHandler deleted: %v", deleted)

		for _, agentLevelOne := range deleted {
			delete(agentLevelOneMap, agentLevelOne)
		}
	}

	// 获取额外佣金配置信息
	var settings []*userGroup.AgentLevelsCommissionRebateSetting
	err = workflow.ExecuteActivity(ctx, l.FetchAgentLevelsCommissionRebateSetting, companyId).Get(ctx, &settings)
	if err != nil {
		return err
	}

	var rebateSettings []*userGroup.AgentCommissionRebateSetting
	err = workflow.ExecuteActivity(ctx, l.FetchAgentCommissionRebateSetting, companyId).Get(ctx, &rebateSettings)
	if err != nil {
		return err
	}

	logx.WithContext(l.ctx).Infof("AgentCommissionRebateProductHandler agentLevelOneMap: %v", agentLevelOneMap)

	// 添加一级代理的公司信息
	var companyUser *users.User
	err = workflow.ExecuteActivity(ctx, l.FetchUserInfoByUserId, companyId).Get(ctx, &companyUser)
	if err != nil {
		return err
	}

	// 按照总代理分组计算
	for _, agentsInfo := range agentLevelOneMap {
		// 校验是否已推送所有数据
		userBetInfo, depositInfo, err := l.checkCommissionDetails(currencys, commissionDate, detailsMap, agentsInfo)
		if err != nil {
			logx.WithContext(l.ctx).Errorf("AgentCommissionRebateProductHandler error: %s, currencys: %v, "+
				"commissionDate: %v", err.Error(), currencys, commissionDate)
			return err
		}
		if len(userBetInfo) > 0 || len(depositInfo) > 0 {
			logx.WithContext(l.ctx).Errorf("AgentCommissionRebateProductHandler report service not push all agent data, "+
				"userBetInfo: %+v, depositInfo: %+v", userBetInfo, depositInfo)
			return errors.New("report rpc service not push all agent data")
		}

		logx.WithContext(l.ctx).Infof("AgentCommissionRebateProductHandler detailsMap: %v", detailsMap)
		logx.WithContext(l.ctx).Infof("AgentCommissionRebateProductHandler agentsInfo: %v", agentsInfo)
		logx.WithContext(l.ctx).Infof("AgentCommissionRebateProductHandler commissionDateMilli: %v", commissionDateMilli)
		logx.WithContext(l.ctx).Infof("AgentCommissionRebateProductHandler exchangeRates: %v", exchangeRates)
		logx.WithContext(l.ctx).Infof("AgentCommissionRebateProductHandler rebateSettings: %v", rebateSettings)

		agentsInfo = append(agentsInfo, companyUser)

		// 计算汇总后的活动金,退水,直属总盈亏,活跃人数,有效盈亏,佣金
		rebateTotals, userMap, ActiveNumberSettingMap, err := l.generateRebateModel(detailsMap, agentsInfo, companyId,
			commissionDateMilli, exchangeRates, rebateSettings, defaultCurrency)
		if err != nil {
			logx.WithContext(l.ctx).Errorf("AgentCommissionRebateProductHandler generate rebate model error: %s", err.Error())
			return err
		}
		if len(rebateTotals) == 0 {
			logx.WithContext(l.ctx).Infof("AgentCommissionRebateProductHandler rebateTotals is empty, companyId: %v, commissionDateMilli: %v", companyId, commissionDateMilli)
			return nil
		}
		logx.WithContext(l.ctx).Infof("AgentCommissionRebateProductHandler generateRebateModel successful, rebateTotals: %+v", rebateTotals)

		// 计算额外佣金,总佣金
		var extraCommissionDetails = []*userGroup.ExtraCommissionDetail{}
		rebateTotals, extraCommissionDetails, err = l.calculateExtraCommission(rebateTotals, settings, userMap, exchangeRates)
		if err != nil {
			logx.WithContext(l.ctx).Errorf("AgentCommissionRebateProductHandler fail to calculate extra commission err: %v", err)
			return err
		}
		logx.WithContext(l.ctx).Infof("AgentCommissionRebateProductHandler calculateExtraCommission successful,"+
			" extraCommissionDetails: %+v", extraCommissionDetails)
		logx.WithContext(l.ctx).Infof("AgentCommissionRebateProductHandler calculateExtraCommission rebateTotals successful,"+
			" rebateTotals: %+v", rebateTotals)

		activeNumberSetting, _ := ActiveNumberSettingMap[companyId]

		limit := 50
		totalTimes := (len(rebateTotals) / limit) + 1
		if totalTimes < ((len(extraCommissionDetails) / limit) + 1) {
			totalTimes = (len(extraCommissionDetails) / limit) + 1
		}

		for i := 0; i < totalTimes; i++ {
			start, end := i*limit, i*limit+limit
			if end > len(rebateTotals) {
				end = len(rebateTotals)
			}
			subRebatesTotal := rebateTotals[start:end]
			start, end = i*limit, i*limit+limit
			if end > len(extraCommissionDetails) {
				end = len(extraCommissionDetails)
			}
			subExtraCommissionDetails := extraCommissionDetails[start:end]

			err = workflow.ExecuteActivity(ctx, l.GenerateAgentCommissionRebatesInfo, exchangeRates,
				settings,
				rebateSettings,
				activeNumberSetting,
				subRebatesTotal,
				subExtraCommissionDetails).Get(ctx, nil)
			if err != nil {
				return err
			}
		}
	}

	return nil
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

	usersBetAmountResp, err := l.svcCtx.RpcCli.GamesRpcClient().GetUsersBetAmount(ctx,
		&games.GetUsersBetAmountRequest{
			Ids:       directlyMemberIdsResp.Ids,
			StartTime: startTime,
			EndTime:   endTime})
	if err != nil {
		logx.WithContext(ctx).Errorf("getAgentActiveDirectlyMemberNum GetUsersBetAmount err: %v", err)
		return 0, nil, err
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

	if usersBetAmountResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(ctx).Errorf("getAgentActiveDirectlyMemberNum: games GetUsersBetAmount rpc err, resp:%+v", usersBetAmountResp.BaseResp)
		return 0, nil, errors.New(usersBetAmountResp.BaseResp.Message)
	}

	if getCompanyOtherInfoResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(ctx).Errorf("getAgentActiveDirectlyMemberNum: system GetCompanyOtherInfo rpc err, resp:%+v", getCompanyOtherInfoResp.BaseResp)
		return 0, nil, errors.New(getCompanyOtherInfoResp.BaseResp.Message)
	}

	logx.WithContext(ctx).Infof("getAgentActiveDirectlyMemberNum usersDepositAmountResp:%+v", usersDepositAmountResp.Data)
	logx.WithContext(ctx).Infof("getAgentActiveDirectlyMemberNum usersBetAmountResp:%+v", usersBetAmountResp.Data)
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
	for userId, v := range usersBetAmountResp.Data {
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

// 计算总盈亏、退水、活动金
func (l *agentLogic) generateRebateModel(detailsMap map[int64][]*userGroup.ListAgentCommissionReportPushInfoItem,
	agentInfos []*users.User, companyId, commissionDate int64, exchangeRates []*userGroup.ExchageRate,
	rebateSettings []*userGroup.AgentCommissionRebateSetting, defaultCurrency string) (

	[]*userGroup.AgentCommissionRebateProductTotal, map[int64]*users.User, map[int64]*userGroup.ActiveNumberSetting, error) {

	if len(detailsMap) == 0 {
		return nil, nil, nil, nil
	}
	userMap := make(map[int64]*users.User, len(agentInfos))
	for _, agentInfo := range agentInfos {
		if agentInfo == nil {
			continue
		}
		userMap[agentInfo.Id] = agentInfo
	}
	// key: 卖出币种-买入币种
	exchageRatesMap := make(map[string]*userGroup.ExchageRate, len(exchangeRates))
	for idx, exchageRate := range exchangeRates {
		key := getExchangeKey(exchageRate.CurrencySell, exchageRate.CurrencyBuy)
		if strings.EqualFold(exchageRate.CurrencySell, exchageRate.CurrencyBuy) {
			exchageRatesMap[key] = &userGroup.ExchageRate{
				CompanyId:    exchageRate.CompanyId,
				CurrencyBuy:  exchageRate.CurrencyBuy,
				CurrencySell: exchageRate.CurrencySell,
				ExchangeRate: decimal.NewFromInt(1).String(),
			}
		} else {
			exchageRatesMap[key] = exchangeRates[idx]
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
			CommissionUniqueKey:                  idMaker.GenerateOrderId(companyId, idMaker.AgentCommission, utils.GetUUID()),
			Currency:                             defaultCurrency,
			CompanyId:                            agentInfo.CompanyId,
			ParentId:                             parentId,
			AgentId:                              agentId,
			AgentLevel:                           agentInfo.AgentLevel,
			Agents:                               agentInfo.Agents,
			CommissionDate:                       commissionDate,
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
		details, ok := detailsMap[agentId]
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
			if detail.Currency == defaultCurrency {
				directMemberTotalProfit = directMemberTotalProfit.Add(directMemberTotalProfitDetail)
				directMemberRebate = directMemberRebate.Add(directMemberRebateDetail)
				promotionAllowance = promotionAllowance.Add(promotionAllowanceDetail)
			} else {
				// 根据汇率计算总盈亏、退水、活动金
				key := getExchangeKey(detail.Currency, defaultCurrency)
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
			startTime := commissionDate
			endTime := getLastNmonthCommissionDate(commissionDate, 1) - 1
			activeNumResp, activeNumberSetting, err := l.getAgentActiveDirectlyMemberNum(l.ctx, companyId, agentId, startTime, endTime, defaultCurrency, exchangeRates)
			if err != nil {
				logx.WithContext(l.ctx).Errorf("generateRebateModel get active directly member num error,"+
					" err: %v, companyId: %v, agentId: %v, startTima: %v, endTime: %v", err, companyId, agentId, commissionDate, commissionDate)
				status = userGroup.AgentCommissionStatus_CalculateActiveNumberErr
			}
			activeMemberNumber = int32(activeNumResp)
			activeNumberSettingMap[companyId] = activeNumberSetting
		}

		// 计算有效盈亏
		// 当月有效盈亏 = 直属会员总盈亏（月）-（直属会员退水+ 活动金 + vip会员佣金）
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
		startTimestampMilli := getLastNmonthCommissionDate(commissionDate, -accumulationMonths)
		endTimestampMilli := commissionDate
		lastNMonthRebatesResp, err := l.svcCtx.RpcCli.AgentCommissionRpcClient().ListAgentCommissionRebateCompanyReport(l.ctx,
			&userGroup.ListAgentCommissionRebateCompanyReportRequest{
				StartTimestampMilli:      startTimestampMilli,
				EndTimestampMilli:        endTimestampMilli,
				Currency:                 defaultCurrency, // 使用公司默认币种查询
				UpperAgentId:             0,
				AgentId:                  agentId,
				MinTotalCommissionAmount: "",
				CompanyId:                companyId,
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
		// 累计利润或有效盈亏或直属会员总盈亏小于0时佣金为零
		rebateSetting := &userGroup.AgentCommissionRebateSetting{}
		if accumulationProfit.LessThanOrEqual(decimal.Zero) || directMemberTotalProfit.LessThanOrEqual(decimal.Zero) ||
			effectiveProfit.LessThanOrEqual(decimal.Zero) {
			commissionAmount = decimal.Zero
		} else {
			commissionAmount, rebateSetting, err = l.calculateCommission(effectiveProfit, accumulationProfit, activeMemberNumber,
				rebateSettings, exchangeRates, defaultCurrency, companyMode)
			if err != nil {
				logx.WithContext(l.ctx).Errorf("generateRebateModel failed to calculate commission rebate rebateSettings: %+v, exchangeRates: %+v, "+
					"err: %v", rebateSettings, exchangeRates, err)
				status = userGroup.AgentCommissionStatus_CalculateCommissionErr
			}
			logx.WithContext(l.ctx).Infof("generateRebateModel commissionAmount: %v, rebateSetting: %v", commissionAmount, rebateSetting)
		}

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

		rebateModels = append(rebateModels, &rebateModel)
	}

	return rebateModels, userMap, activeNumberSettingMap, nil
}
