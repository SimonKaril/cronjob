package agent

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"time"

	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/cronjob/base"
	"git.168tzi.com/cash/cronjob/internal/workflows/temporal"
	"github.com/shopspring/decimal"
	"github.com/zeromicro/go-zero/core/logx"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
)

type AgentCommissionRebateParam struct {
	Timezone    string
	MonthOffset int
	CompanyId   int64
}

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
			Args:      []interface{}{AgentCommissionRebateParam{Timezone: timezone, MonthOffset: 0, CompanyId: 0}},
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

func (l *agentLogic) AgentCommissionRebate(ctx workflow.Context, param AgentCommissionRebateParam) error {
	l.newTraceCtx()
	logger := workflow.GetLogger(ctx)
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())
	ctx = workflow.WithChildOptions(ctx, temporal.DefaultChildWorkflowOptions())
	companyInfoList, err := l.svcCtx.RpcCli.UserRpcClient().GetCompanyList(l.ctx, &users.GetCompanyListRequest{})
	if err != nil {
		logger.Error("AgentCommissionRebateProductHandler GetCompanyList error", "error", err.Error())
		return err
	}
	if companyInfoList == nil || companyInfoList.BaseResp == nil ||
		companyInfoList.BaseResp.Code != svcErr.Success ||
		len(companyInfoList.ElementList) == 0 {
		return err
	}

	for _, companyInfo := range companyInfoList.ElementList {
		if companyInfo == nil || companyInfo.Company == nil ||
			companyInfo.Company.User == nil || companyInfo.Company.CompanyExtra == nil ||
			companyInfo.Company.CompanyExtra.Timezone != param.Timezone || (param.CompanyId != 0 && companyInfo.Company.User.Id != param.CompanyId) {
			continue
		}
		companyId := companyInfo.Company.User.CompanyId
		companyMode := companyInfo.Company.User.CompanyMode
		defaultCurrency := companyInfo.Company.User.DefaultCurrency

		err := workflow.ExecuteChildWorkflow(ctx, l.CompanyCommissionRebateProductHandler, param.Timezone, companyId, companyMode, defaultCurrency, nil, param.MonthOffset).Get(ctx, nil)
		if err != nil {
			logger.Error("agentCommissionRebateProductCron error",
				"error", err,
				"timezone", param.Timezone,
				"companyId", companyId)
			return err
		}
		workflow.Sleep(ctx, time.Duration(rand.Int32N(100))*time.Millisecond)
	}
	return nil
}

func (l *agentLogic) CompanyCommissionRebateProductHandler(ctx workflow.Context, timezone string, companyId int64, companyMode int32, defaultCurrency string, agentLevelOnes []int64, monthOffset int) error {
	logger := workflow.GetLogger(ctx)
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())
	ctx = workflow.WithChildOptions(ctx, temporal.DefaultChildWorkflowOptions())
	logger.Info("AgentCommissionRebateProductHandler",
		"timezone", timezone,
		"companyId", companyId,
		"companyMode", companyMode,
		"defaultCurrency", defaultCurrency)

	tz, err := time.LoadLocation(timezone)

	if err != nil {
		logger.Error("LoadLocation error", "error", err.Error())
		return nil
	}

	commissionTime := workflow.Now(ctx).In(tz).AddDate(0, monthOffset, 0)

	lasterMonthStr := commissionTime.AddDate(0, -1, 0).In(tz).Format(base.YearMonthFormat)
	commissionDate, err := time.ParseInLocation(base.YearMonthFormat, lasterMonthStr, tz)
	if err != nil {
		logger.Error("AgentCommissionRebateProductHandler commissionDate parse timezone error", "error", err.Error())
		return nil
	}
	commissionDateMilli := commissionDate.In(tz).UnixMilli()
	logger.Info("AgentCommissionRebateProductHandler time info",
		"commissionTime", commissionTime,
		"lasterMonthStr", lasterMonthStr,
		"commissionDate", commissionDate,
		"tz", tz.String())

	endTimeStr := commissionTime.In(tz).Format(base.YearMonthFormat)
	endTime, err := time.ParseInLocation(base.YearMonthFormat, endTimeStr, tz)
	if err != nil {
		logger.Error("AgentCommissionRebateProductHandler endTime parse timezone error", "error", err.Error())
		return nil
	}
	endTimestampMilli := endTime.UnixMilli() - 1

	// 1. 获取公司上个月所有币种
	var currencies []string
	err = workflow.ExecuteActivity(ctx, l.GetCurrenciesActivity, companyId, commissionDateMilli, endTimestampMilli).Get(ctx, &currencies)
	if err != nil {
		logger.Error("AgentCommissionRebateProductHandler GetCurrenciesActivity error", "error", err.Error())
		return nil
	}
	logger.Info("AgentCommissionRebateProductHandler currencys", "currencys", currencies)

	var details []*userGroup.ListAgentCommissionReportPushInfoItem
	err = workflow.ExecuteActivity(ctx, l.FetchAgentCommissionReportPushInfo, commissionDateMilli, companyId).Get(ctx, &details)
	if err != nil {
		return nil
	}

	if len(details) == 0 {
		logger.Info("AgentCommissionRebateProductHandler list agent commission report details is nil",
			"companyID", companyId,
			"commissionDate", commissionDate,
			"commissionDateMilli", commissionDateMilli)
		return nil
	}
	detailsMap, _ := l.groupByAgentId(details)

	// 2. 获取公司上月汇率
	// exchangeRates, err := l.getExchengeRates(companyId, endTimestampMilli)
	var exchangeRates []*userGroup.ExchageRate
	err = workflow.ExecuteActivity(ctx, l.GetExchengeRatesActivity, companyId, endTimestampMilli).Get(ctx, &exchangeRates)
	if err != nil {
		logger.Error("AgentCommissionRebateProductHandler fail to get exchengeRates",
			"error", err,
			"companyId", companyId,
			"endTimestampMilli", endTimestampMilli)
		return nil
	}

	if companyMode == int32(users.CompanyMode_Cash) && len(exchangeRates) == 0 {
		logger.Error("AgentCommissionRebateProductHandler exchange rates is empty",
			"companyId", companyId,
			"endTimestampMilli", endTimestampMilli)
		return nil
	}

	// 信用公司只使用默认币种下注
	if companyMode == int32(users.CompanyMode_Credit) && len(exchangeRates) == 0 {
		exchangeRates = []*userGroup.ExchageRate{
			{
				CompanyId:    companyId,
				CurrencyBuy:  defaultCurrency,
				CurrencySell: defaultCurrency,
				ExchangeRate: decimal.NewFromInt(1).String(),
			},
		}
	}

	logger.Info("AgentCommissionRebateProductHandler exchangeRates", "exchangeRates", exchangeRates)

	// 添加一级代理的公司信息
	var companyUser *users.User
	err = workflow.ExecuteActivity(ctx, l.FetchUserInfoByUserId, companyId).Get(ctx, &companyUser)
	if err != nil {
		return nil
	}

	// 获取该公司下所有分成模式为'返佣金'模式代理账号信息, 并按照总代分组
	var agentLevelOneMap map[int64][]*users.User
	err = workflow.ExecuteActivity(ctx, l.GetUserInfosByCompanyIdActivity, companyId, companyUser.CreateTime, endTimestampMilli).Get(ctx, &agentLevelOneMap) // 限制获取的代理注册时间为公司创建时间到代理返佣报表当月最后一刻
	if err != nil {
		logger.Error("AgentCommissionRebateProductHandler get userInfosByCompanyId error", "error", err.Error())
		return nil
	}

	// 删除非指定的一级代理
	if len(agentLevelOnes) > 0 {
		deleted := make([]int64, 0, len(agentLevelOneMap))
		for agentOneId, _ := range agentLevelOneMap {
			if ok := slices.Contains(agentLevelOnes, agentOneId); !ok {
				deleted = append(deleted, agentOneId)
			}
		}

		logger.Error("AgentCommissionRebateProductHandler deleted", "deleted", deleted)

		for _, agentLevelOne := range deleted {
			delete(agentLevelOneMap, agentLevelOne)
		}
	}

	// 获取额外佣金配置信息
	var settings []*userGroup.AgentLevelsCommissionRebateSetting
	err = workflow.ExecuteActivity(ctx, l.FetchAgentLevelsCommissionRebateSetting, companyId).Get(ctx, &settings)
	if err != nil {
		return nil
	}

	var rebateSettings []*userGroup.AgentCommissionRebateSetting
	err = workflow.ExecuteActivity(ctx, l.FetchAgentCommissionRebateSetting, companyId).Get(ctx, &rebateSettings)
	if err != nil {
		return nil
	}

	logger.Info("AgentCommissionRebateProductHandler agentLevelOneMap", "agentLevelOneMap", agentLevelOneMap)

	l.agentCommissionData = AgentCommissionData{
		currencies:          currencies,
		commissionDate:      commissionDate,
		detailsMap:          detailsMap,
		company:             companyUser,
		commissionDateMilli: commissionDateMilli,
		exchangeRates:       exchangeRates,
		rebateSettings:      rebateSettings,
		settings:            settings,
	}

	l.agentCommissionData = AgentCommissionData{
		currencies:          currencies,
		commissionDate:      commissionDate,
		detailsMap:          detailsMap,
		company:             companyUser,
		commissionDateMilli: commissionDateMilli,
		exchangeRates:       exchangeRates,
		rebateSettings:      rebateSettings,
		settings:            settings,
	}

	// 按照总代理分组计算
	for _, agentsInfo := range agentLevelOneMap {
		err := workflow.ExecuteChildWorkflow(ctx, l.AgentCommissionRebateProductHandler, agentsInfo).Get(ctx, nil)
		if err != nil {
			continue
		}
	}

	return nil
}

func (l *agentLogic) AgentCommissionRebateProductHandler(ctx workflow.Context, agentsInfo []*users.User) error {
	logger := workflow.GetLogger(ctx)
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())
	// 校验是否已推送所有数据
	var checkCommissionDetailsResp CheckCommissionDetailsResp
	err := workflow.ExecuteActivity(ctx, l.CheckCommissionDetailsActivity, agentsInfo).Get(ctx, &checkCommissionDetailsResp)
	if err != nil {
		logger.Error("AgentCommissionRebateProductHandler error",
			"error", err.Error(),
			"currencys", l.agentCommissionData.currencies,
			"commissionDate", l.agentCommissionData.commissionDate)
		return err
	}
	if len(checkCommissionDetailsResp.SumValidBetAmountInfo) > 0 || len(checkCommissionDetailsResp.DepositInfo) > 0 {
		logger.Error("AgentCommissionRebateProductHandler report service not push all agent data",
			"userBetInfo", checkCommissionDetailsResp.SumValidBetAmountInfo,
			"depositInfo", checkCommissionDetailsResp.DepositInfo)
		return err
	}

	logger.Info("AgentCommissionRebateProductHandler agentCommissionData", "agentCommissionData", l.agentCommissionData)
	logger.Info("AgentCommissionRebateProductHandler agentsInfo", "agentsInfo", agentsInfo)

	agentsInfo = append(agentsInfo, l.agentCommissionData.company)

	// 计算汇总后的活动金,退水,直属总盈亏,活跃人数,有效盈亏,佣金
	var generateRebateModelResp GenerateRebateModelResp
	err = workflow.ExecuteActivity(ctx, l.GenerateRebateModelActivity, agentsInfo).Get(ctx, &generateRebateModelResp)
	rebateTotals := generateRebateModelResp.AgentCommissionRebateProductTotals
	userMap := generateRebateModelResp.UserMap
	ActiveNumberSettingMap := generateRebateModelResp.ActiveNumberSetting
	if err != nil {
		logger.Error("AgentCommissionRebateProductHandler generate rebate model error", "error", err.Error())
		return err
	}
	if len(rebateTotals) == 0 {
		logger.Info("AgentCommissionRebateProductHandler rebateTotals is empty", "companyId", l.agentCommissionData.company.Id, "commissionDateMilli", l.agentCommissionData.commissionDateMilli)
		return err
	}
	logger.Info("AgentCommissionRebateProductHandler generateRebateModel successful", "rebateTotals", rebateTotals)

	// 计算额外佣金,总佣金
	var extraCommissionDetails = []*userGroup.ExtraCommissionDetail{}
	rebateTotals, extraCommissionDetails, err = l.calculateExtraCommission(rebateTotals, l.agentCommissionData.settings, userMap, l.agentCommissionData.exchangeRates)
	if err != nil {
		logger.Error("AgentCommissionRebateProductHandler fail to calculate extra commission err", "error", err)
		return err
	}
	logger.Info("AgentCommissionRebateProductHandler calculateExtraCommission successful",
		"extraCommissionDetails", extraCommissionDetails)
	logger.Info("AgentCommissionRebateProductHandler calculateExtraCommission rebateTotals successful",
		"rebateTotals", rebateTotals)

	activeNumberSetting := ActiveNumberSettingMap[l.agentCommissionData.company.Id]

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
		if start > len(rebateTotals) {
			start = len(rebateTotals)
		}
		subRebatesTotal := rebateTotals[start:end]
		start, end = i*limit, i*limit+limit
		if end > len(extraCommissionDetails) {
			end = len(extraCommissionDetails)
		}
		if start > len(extraCommissionDetails) {
			start = len(extraCommissionDetails)
		}
		subExtraCommissionDetails := extraCommissionDetails[start:end]

		err = workflow.ExecuteActivity(ctx, l.GenerateAgentCommissionRebatesInfo,
			activeNumberSetting,
			subRebatesTotal,
			subExtraCommissionDetails).Get(ctx, nil)
		if err != nil {
			return err
		}
	}
	return nil
}
