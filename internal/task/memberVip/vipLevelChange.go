package memberVip

import (
	"errors"
	"git.168tzi.com/cash/common/metadata"
	"git.168tzi.com/cash/cronjob/base"
	"github.com/zeromicro/go-zero/core/service"
	"io"
	"time"

	"git.168tzi.com/cash/common/protocol/cashFlow"
	"git.168tzi.com/cash/common/protocol/currency"
	"git.168tzi.com/cash/common/protocol/games"
	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/cronjob/dao/model"
	"github.com/shopspring/decimal"
	"github.com/zeromicro/go-zero/core/logx"
)

func (l *vipLogic) VipLevelChange(timezone string) {
	// 获取全平台公司列表
	companies, err := l.svcCtx.RpcCli.UserRpcClient().GetCompanyList(l.ctx, &users.GetCompanyListRequest{})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("GetCompanyList failed: %v", err)
		return
	}
	if companies.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("GetCompanyList failed: %v", companies.BaseResp.Message)
		return
	}
	// 遍历公司
	for _, company := range companies.ElementList {
		if company.Company.CompanyExtra.Timezone != timezone {
			continue
		}
		func() {
			defer func() {
				// 写入VipLevelChangeRecord记录
				vipLevelChangeRecord := &model.VipLevelChangeRecord{CompanyId: company.Company.User.CompanyId, Account: company.Company.User.Account, VipLevelChangeAt: time.Now().UnixMilli()}
				err = l.svcCtx.DBOperator.VipLevelChangeRecordDao.Save(l.ctx, vipLevelChangeRecord)
				if err != nil {
					logx.WithContext(l.ctx).Errorf("VipLevelChange Save VipLevelChangeRecord err req(%v) err(%v)", &vipLevelChangeRecord, err)
					return
				}
			}()
			// 获取公司Vip配置
			vipConfig, err := l.svcCtx.RpcCli.MemberVipRpcClient().ListVipConfig(l.ctx, &userGroup.ListVipConfigRequest{CompanyId: company.Company.User.Id})
			if len(vipConfig.VipLevelWithConfigs) == 0 {
				return
			}
			if err != nil {
				logx.WithContext(l.ctx).Errorf("ListVipConfig err req(%v) err(%v): %v", company.Company.User.Id, err)
				return
			}
			if vipConfig.BaseResp.Code != svcErr.Success {
				logx.WithContext(l.ctx).Errorf("ListVipConfig err req(%v) err(%v): %v", company.Company.User.Id, vipConfig.BaseResp.Message)
				return
			}
			ListUserIdsResp, err := l.svcCtx.RpcCli.UserRpcClient().ListUserIdsByCompany(l.ctx, &users.ListUserIdsByCompanyRequest{CompanyId: []int64{company.Company.User.Id}})
			if err != nil {
				logx.WithContext(l.ctx).Errorf("ListUserIdsByCompany rpc err req(%v) err(%v)", &company.Company.User.Id, err)
				return
			}
			if ListUserIdsResp.BaseResp.Code != svcErr.Success {
				logx.WithContext(l.ctx).Errorf("ListUserIdsByCompany rpc err req(%v) err(%v)", &company.Company.User.Id, ListUserIdsResp.BaseResp.Message)
				return
			}
			logx.WithContext(l.ctx).Infof("ListUserIdsByCompany for company(%s) ListUserIdsResp UserIds Length(%v)", company.Company.User.Account, len(ListUserIdsResp.UserIds))
			vipMemberIds := make(map[int64]bool, len(ListUserIdsResp.UserIds))
			stream, err := l.svcCtx.RpcCli.MemberVipRpcClient().StreamVipMember(l.ctx, &userGroup.StreamVipMemberRequest{CompanyId: company.Company.User.Id, IncludeZero: true})
			if err != nil {
				logx.WithContext(l.ctx).Errorf("StreamVipMember rpc err req(%v) err(%v)", &company.Company.User.Id, err)
				return
			}
			// 获取汇率
			exchangeRate, err := l.getExchangeRate(company.Company)
			if err != nil {
				return
			}
			logx.WithContext(l.ctx).Infof("ExchangeRate for company(%s) exchangeRate(%v)", company.Company.User.Account, exchangeRate)
			for {
				resp, err := stream.Recv()
				if err != nil {
					if err == io.EOF {
						break
					}
					logx.WithContext(l.ctx).Errorf("StreamVipMember rpc err req(%v) err(%v)", &company.Company.User.Id, err)
					return
				}
				if resp.BaseResp.Code != svcErr.Success {
					logx.WithContext(l.ctx).Infof("StreamVipMember rpc err resp(%v)", resp.BaseResp)
					return
				}
				logx.WithContext(l.ctx).Infof("Recv VipMember with page(%d) and pageSize(%d)", resp.Pagination.Page, resp.Pagination.PageSize)
				if len(resp.VipMembers) == 0 {
					logx.WithContext(l.ctx).Infof("StreamVipMember recv empty VipMember")
					break
				}
				bets, err := l.getUserBetAmount(resp.VipMembers, exchangeRate, base.Maintain)
				if err != nil {
					return
				}
				// downgrade_time处理
				for i, member := range resp.VipMembers {
					if member.VipMember.DowngradeAt == 0 {
						resp.VipMembers[i].VipMember.DowngradeAt = company.Company.User.CreateTime
					}
				}
				deposits, err := l.getUserDeposit(resp.VipMembers, exchangeRate)
				if err != nil {
					return
				}
				for _, member := range resp.VipMembers {
					vipMemberIds[member.VipMember.UserId] = true
					// 如果会员等级不为空，检查是否已到保级周期
					if member.VipMember.CurrentLevelId != 0 {
						retent, err := l.levelRetention(vipConfig.VipLevelWithConfigs, member, bets[member.VipMember.UserId])
						if err != nil {
							return
						}
						if !retent {
							continue
						}
					}
					for i := int(member.CurrentLevel.Level); i < len(vipConfig.VipLevelWithConfigs); i++ {
						nextLevel := vipConfig.VipLevelWithConfigs[i]
						promoted, err := l.levelPromotion(nextLevel, member, exchangeRate, deposits[member.VipMember.UserId])
						if err != nil {
							return
						}
						if !promoted {
							break
						}
					}
				}
			}
			nonVipMember := make([]*userGroup.VipMemberWithLevelAndConfig, 0, len(ListUserIdsResp.UserIds))
			for _, id := range ListUserIdsResp.UserIds {
				if !vipMemberIds[id] {
					nonVipMember = append(nonVipMember, &userGroup.VipMemberWithLevelAndConfig{
						VipMember: &userGroup.VipMember{
							UserId:        id,
							CompanyId:     company.Company.User.Id,
							TotalDeposit:  "0",
							TotalCashFlow: "0",
							DowngradeAt:   company.Company.User.CreateTime,
						},
					})
				}
			}
			if len(nonVipMember) == 0 {
				return
			}

			deposit, err := l.getUserDeposit(nonVipMember, exchangeRate)
			if err != nil {
				return
			}

			for _, member := range nonVipMember {
				for i := 0; i < len(vipConfig.VipLevelWithConfigs); i++ {
					nextLevel := vipConfig.VipLevelWithConfigs[i]
					logx.WithContext(l.ctx).Infof("VipLevelChange for member(%v) to level(%v)", member, nextLevel)
					promoted, err := l.levelPromotion(nextLevel, member, exchangeRate, deposit[member.VipMember.UserId])
					if err != nil {
						return
					}
					if !promoted {
						break
					}
				}
			}
		}()
	}
}

func (l *vipLogic) levelRetention(vipConfigs []*userGroup.VipLevelWithConfig, member *userGroup.VipMemberWithLevelAndConfig, betAmount decimal.Decimal) (bool, error) {
	vipLevelConfig := member.VipLevelConfig
	startTimeStamp := member.VipMember.LevelMaintainAt
	maintainPeriod := int64((vipLevelConfig.MaintainPeriod * 24 * 60) * 60 * 1000)
	if l.svcCtx.Config.Mode == service.DevMode || l.svcCtx.Config.Mode == service.TestMode {
		maintainPeriod = int64((vipLevelConfig.MaintainPeriod * 10) * 60 * 1000) // 测试环境下10分钟为一天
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

func (l *vipLogic) levelPromotion(nextLevel *userGroup.VipLevelWithConfig, member *userGroup.VipMemberWithLevelAndConfig, exchangeRate map[string]decimal.Decimal, deposit decimal.Decimal) (bool, error) {
	nextLevelRequirement := nextLevel.VipLevelConfig

	now := l.nowTime

	logx.WithContext(l.ctx).Infof("VipLevelChange for member(%d) to level(%d) with deposit(%s)", member.VipMember.UserId, nextLevel.VipLevel.Id, deposit.String())

	if deposit.Add(decimal.RequireFromString(member.VipMember.TotalDeposit)).LessThan(decimal.RequireFromString(nextLevelRequirement.TotalDeposit)) {
		return false, nil
	}

	betAmount, err := l.getUserBetAmount([]*userGroup.VipMemberWithLevelAndConfig{member}, exchangeRate, base.Downgrade)
	if err != nil {
		return false, err
	}

	logx.WithContext(l.ctx).Infof("VipLevelChange for member(%d) to level(%d) with betAmount(%s)", member.VipMember.UserId, nextLevel.VipLevel.Id, betAmount[member.VipMember.UserId].String())

	if betAmount[member.VipMember.UserId].Add(decimal.RequireFromString(member.VipMember.TotalCashFlow)).LessThan(decimal.RequireFromString(nextLevelRequirement.CashFlowRequired)) {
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
	vipMember.TotalDeposit = decimal.Zero.String()
	vipMember.TotalCashFlow = decimal.Zero.String()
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

func (l *vipLogic) changeIsVip(userId int64, isVip bool) (*users.User, error) {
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

func (l *vipLogic) getUserBetAmount(members []*userGroup.VipMemberWithLevelAndConfig, exchangeRate map[string]decimal.Decimal, startTime base.StartTimeType) (map[int64]decimal.Decimal, error) {
	betAmountReq := &games.SumValidBetAmountByUnionAllRequest{
		UserList: make([]*games.BetUserList, 0, len(members)),
	}
	for _, member := range members {
		var start int64
		if startTime == base.Maintain {
			start = member.VipMember.LevelMaintainAt
		} else if startTime == base.Downgrade {
			start = member.VipMember.DowngradeAt
		}
		betAmountReq.UserList = append(betAmountReq.UserList, &games.BetUserList{
			UserId:         member.VipMember.UserId,
			StartTimeStamp: start,
			EndTimeStamp:   l.nowTime,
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

func (l *vipLogic) getUserDeposit(members []*userGroup.VipMemberWithLevelAndConfig, exchangeRate map[string]decimal.Decimal) (map[int64]decimal.Decimal, error) {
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

func (l *vipLogic) getExchangeRate(company *users.Company) (map[string]decimal.Decimal, error) {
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
		logx.WithContext(l.ctx).Errorf("ListVipLevel err req(%v) err(%v)", &currencyReq, err)
		return nil, err
	}
	if currencyResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("ListVipLevel err req(%v) err(%v)", &currencyReq, currencyResp.BaseResp.Message)
		return nil, errors.New(currencyResp.BaseResp.Message)
	}
	for _, v := range currencyResp.Info {
		exchangeRate[v.TargetCurrency] = decimal.RequireFromString(v.ExchangeRate)
	}
	return exchangeRate, nil
}
