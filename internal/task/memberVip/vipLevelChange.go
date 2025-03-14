package memberVip

import (
	"errors"
	"git.168tzi.com/cash/common/metadata"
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
			logx.WithContext(l.ctx).Infof("ListUserIdsByCompany for company(%s) ListUserIdsResp UserIds(%v)", company.Company.User.Account, ListUserIdsResp.UserIds)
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
				for _, member := range resp.VipMembers {
					vipMemberIds[member.VipMember.UserId] = true
					// 如果会员等级不为空，检查是否已到保级周期
					if member.VipMember.CurrentLevelId != 0 {
						retent, err := l.levelRetention(vipConfig.VipLevelWithConfigs, member, exchangeRate)
						if err != nil {
							return
						}
						if !retent {
							continue
						}
					}
					for i := int(member.CurrentLevel.Level); i < len(vipConfig.VipLevelWithConfigs); i++ {
						nextLevel := vipConfig.VipLevelWithConfigs[i]
						promoted, err := l.levelPromotion(nextLevel, member, company.Company, exchangeRate)
						if err != nil {
							return
						}
						if !promoted {
							break
						}
					}
				}
			}
			for _, id := range ListUserIdsResp.UserIds {
				if vipMemberIds[id] {
					continue
				}
				emptyMember := &userGroup.VipMemberWithLevelAndConfig{
					VipMember: &userGroup.VipMember{UserId: id, TotalDeposit: "0", TotalCashFlow: "0"},
				}
				for i := 0; i < len(vipConfig.VipLevelWithConfigs); i++ {
					nextLevel := vipConfig.VipLevelWithConfigs[i]
					logx.WithContext(l.ctx).Infof("VipLevelChange for member(%v) to level(%v)", emptyMember, nextLevel)
					promoted, err := l.levelPromotion(nextLevel, emptyMember, company.Company, exchangeRate)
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

func (l *vipLogic) levelRetention(vipConfigs []*userGroup.VipLevelWithConfig, member *userGroup.VipMemberWithLevelAndConfig, exchangeRate map[string]decimal.Decimal) (bool, error) {
	vipLevelConfig := member.VipLevelConfig
	startTimeStamp := member.VipMember.LevelMaintainAt
	maintainPeriod := int64((vipLevelConfig.MaintainPeriod*24*60 - 10) * 60 * 1000)
	if l.svcCtx.Config.Mode == service.DevMode || l.svcCtx.Config.Mode == service.TestMode {
		maintainPeriod = int64((vipLevelConfig.MaintainPeriod*10 - 1) * 60 * 1000) // 测试环境下10分钟为一天
	}
	now := time.Now().UnixMilli()
	// 如果保级周期已到，验证保级规则
	if (now - startTimeStamp) > maintainPeriod {
		endTimeStamp := startTimeStamp + maintainPeriod
		// 获取累计流水
		betAmount, err := l.getUserBetAmount(member.VipMember.UserId, startTimeStamp, endTimeStamp, exchangeRate)
		if err != nil {
			return false, err
		}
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

func (l *vipLogic) levelPromotion(nextLevel *userGroup.VipLevelWithConfig, member *userGroup.VipMemberWithLevelAndConfig, company *users.Company, exchangeRate map[string]decimal.Decimal) (bool, error) {
	nextLevelRequirement := nextLevel.VipLevelConfig

	startTimeStamp := member.VipMember.DowngradeAt
	if startTimeStamp == 0 {
		startTimeStamp = company.User.CreateTime
	}

	// 获取累计流水
	betAmount, err := l.getUserBetAmount(member.VipMember.UserId, startTimeStamp, 0, exchangeRate)
	if err != nil {
		return false, err
	}

	logx.WithContext(l.ctx).Infof("Cronjob VipLevelChange member %d ValidBet: %s", member.VipMember.UserId, betAmount.String())

	// 获取累计充值
	totalDeposit := decimal.NewFromInt(0)
	now := time.Now().UnixMilli()

	for c, v := range exchangeRate {
		depositReq := cashFlow.SumAmountForUserDepositRequest{
			UserId:          member.VipMember.UserId,
			Currency:        c,
			CreateTimeStart: member.VipMember.DowngradeAt,
			CreateTimeEnd:   now,
		}
		depositResp, err := l.svcCtx.RpcCli.CashFlowRpcClient().SumAmountForUserDeposit(l.ctx, &depositReq)
		if err != nil {
			logx.WithContext(l.ctx).Errorf("SumAmountForUserDeposit err req(%v) err(%v)", &depositReq, err)
			return false, err
		}
		if depositResp.BaseResp.Code != svcErr.Success {
			logx.WithContext(l.ctx).Errorf("SumAmountForUserDeposit err req(%v) err(%v)", &depositReq, depositResp.BaseResp.Message)
			return false, errors.New(depositResp.BaseResp.Message)
		}
		totalDeposit = totalDeposit.Add(decimal.RequireFromString(depositResp.Sum).Div(v))
	}

	logx.WithContext(l.ctx).Infof("Cronjob VipLevelChange member %d totalDeposit: %s", member.VipMember.UserId, totalDeposit.String())

	totalCashFlow := betAmount.Add(decimal.RequireFromString(member.VipMember.TotalCashFlow)).Round(2)
	totalDeposit = totalDeposit.Add(decimal.RequireFromString(member.VipMember.TotalDeposit)).Round(2)

	if totalCashFlow.GreaterThanOrEqual(decimal.RequireFromString(nextLevelRequirement.CashFlowRequired)) &&
		totalDeposit.GreaterThanOrEqual(decimal.RequireFromString(nextLevelRequirement.TotalDeposit)) {
		logx.WithContext(l.ctx).Infof("Cronjob VipLevelChange for member %d level up to vipLevel %s", member.VipMember.UserId, nextLevel.VipLevel.VipType)
		createVipRewardReq := &userGroup.CreateVipRewardRequest{
			VipLevelId: nextLevel.VipLevel.Id,
			VipReward: &userGroup.VipReward{
				CompanyId:      company.User.Id,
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
			vipMember.CompanyId = company.User.Id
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
	return false, nil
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

func (l *vipLogic) getUserBetAmount(userId int64, startTimeStamp int64, endTimeStamp int64, exchangeRate map[string]decimal.Decimal) (decimal.Decimal, error) {
	betAmountReq := &games.SumValidBetAmountRequest{
		UserList: []*games.BetUserList{
			{
				UserId:         userId,
				StartTimeStamp: startTimeStamp,
				EndTimeStamp:   endTimeStamp,
			},
		},
	}
	betAmountResp, err := l.svcCtx.RpcCli.GamesRpcClient().SumValidBetAmount(l.ctx, betAmountReq)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("SumValidBetAmount err req(%v) err(%v)", betAmountReq, err)
		return decimal.Zero, err
	}
	if betAmountResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("SumValidBetAmount err req(%v) err(%v)", betAmountReq, betAmountResp.BaseResp.Message)
		return decimal.Zero, errors.New(betAmountResp.BaseResp.Message)
	}
	betAmount := decimal.Zero
	for _, b := range betAmountResp.List {
		if _, exist := exchangeRate[b.Currency]; !exist {
			continue
		}
		betAmount = betAmount.Add(decimal.RequireFromString(b.Amount).Div(exchangeRate[b.Currency]))
	}
	return betAmount, nil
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
