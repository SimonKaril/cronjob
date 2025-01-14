package memberVip

import (
	"errors"
	"time"

	"git.168tzi.com/cash/common/protocol/cashFlow"
	"git.168tzi.com/cash/common/protocol/currency"
	"git.168tzi.com/cash/common/protocol/games"
	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"github.com/shopspring/decimal"
	"github.com/zeromicro/go-zero/core/logx"
)

const pageSize = 5000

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
		// 获取公司Vip配置
		vipConfig, err := l.svcCtx.RpcCli.MemberVipRpcClient().ListVipConfig(l.ctx, &userGroup.ListVipConfigRequest{CompanyId: company.Company.User.Id})
		if len(vipConfig.VipLevelWithConfigs) == 0 {
			continue
		}
		if err != nil {
			logx.WithContext(l.ctx).Errorf("ListVipConfig failed: %v", err)
			return
		}
		if vipConfig.BaseResp.Code != svcErr.Success {
			logx.WithContext(l.ctx).Errorf("ListVipConfig failed: %v", vipConfig.BaseResp.Message)
			return
		}
		// 获取公司所有会员
		members, err := l.listAllMember(company.Company.User.Id)
		if err != nil {
			logx.WithContext(l.ctx).Errorf("listAllMember failed: %v", err)
			return
		}
		// 遍历公司会员
		for _, member := range members {
			// 获取会员Vip等级
			vipLevel, err := l.svcCtx.RpcCli.MemberVipRpcClient().GetMemberVip(l.ctx, &userGroup.GetMemberVipRequest{UserId: member.User.Id})
			if err != nil {
				logx.WithContext(l.ctx).Errorf("GetMemberVip err req(%v) err(%v)", member.User.Id, err)
				return
			}
			if vipLevel.BaseResp.Code != svcErr.Success {
				logx.WithContext(l.ctx).Errorf("GetMemberVip err req(%v) err(%v)", member.User.Id, vipLevel.BaseResp.Message)
				return
			}
			// 如果会员等级不为空，检查是否已到保级周期
			if vipLevel.VipLevel.Level != 0 {
				retent, err := l.levelRetention(vipConfig, vipLevel, member)
				if err != nil {
					return
				}
				if !retent {
					continue
				}
			}
			for i := int(vipLevel.VipLevel.Level); i < len(vipConfig.VipLevelWithConfigs); i++ {
				nextLevel := vipConfig.VipLevelWithConfigs[i]
				promoted, err := l.levelPromotion(nextLevel, vipLevel, member, company.Company)
				if err != nil {
					return
				}
				if !promoted {
					break
				}
			}
		}
	}
}

func (l *vipLogic) levelRetention(vipConfig *userGroup.ListVipConfigResponse, vipLevel *userGroup.GetMemberVipResponse, member *users.Member) (bool, error) {
	vipLevelConfig := vipConfig.VipLevelWithConfigs[vipLevel.VipLevel.Level-1].VipLevelConfig
	startTimeStamp := vipLevel.VipMember.LevelUpdatedAt
	maintainPeriod := int64(vipLevelConfig.MaintainPeriod * 60 * 1000) // 暂时将maintainPeriod单位改成分钟用于测试
	now := time.Now().UnixMilli()
	// 如果保级周期已到，验证保级规则
	if (now - startTimeStamp) > maintainPeriod {
		endTimeStamp := startTimeStamp + maintainPeriod
		betAmountReq := &games.SumValidBetAmountRequest{
			UserList: []*games.BetUserList{
				{
					UserId:         member.User.Id,
					StartTimeStamp: startTimeStamp,
					EndTimeStamp:   endTimeStamp,
				},
			},
		}
		// 获取会员保级周期内流水
		betAmount, err := l.svcCtx.RpcCli.GamesRpcClient().SumValidBetAmount(l.ctx, betAmountReq)
		if err != nil {
			logx.WithContext(l.ctx).Errorf("SumValidBetAmount err req(%v) err(%v)", betAmountReq, err)
			return false, err
		}
		if betAmount.BaseResp.Code != svcErr.Success {
			logx.WithContext(l.ctx).Errorf("SumValidBetAmount err req(%v) err(%v)", betAmountReq, betAmount.BaseResp.Message)
			return false, errors.New(betAmount.BaseResp.Message)
		}
		vipMember := vipLevel.VipMember
		vipMember.LevelMaintainAt = now
		if len(betAmount.List) == 0 || betAmount.List[0].Amount < vipLevelConfig.MaintainCashFlow {
			// 保级周期内流水不满足保级流水，降级
			vipMember.LevelUpdatedAt = now
			vipMember.DowngradeAt = now
			if vipLevel.VipLevel.Level == 1 {
				// 如果从vip降级为普通会员，更改MemberExtra中IsVip的值
				vipMember.CurrentLevelId = 0
				err := l.changeIsVip(member, false)
				if err != nil {
					return false, err
				}
			} else {
				vipMember.CurrentLevelId = vipConfig.VipLevelWithConfigs[vipLevel.VipLevel.Level-2].VipLevel.Id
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
			vipLevel.VipMember = resp.VipMember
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
		vipLevel.VipMember = resp.VipMember
		return true, nil
	}
	return true, nil
}

func (l *vipLogic) levelPromotion(nextLevel *userGroup.VipLevelWithConfig, vipLevel *userGroup.GetMemberVipResponse, member *users.Member, company *users.Company) (bool, error) {
	nextLevelRequirement := nextLevel.VipLevelConfig

	startTimeStamp := vipLevel.VipMember.DowngradeAt
	if startTimeStamp == 0 {
		startTimeStamp = member.User.CreateTime
	}

	// 获取累计流水
	betAmountReq := &games.SumValidBetAmountRequest{
		UserList: []*games.BetUserList{
			{
				UserId:         member.User.Id,
				StartTimeStamp: startTimeStamp,
			},
		},
	}
	betAmount, err := l.svcCtx.RpcCli.GamesRpcClient().SumValidBetAmount(l.ctx, betAmountReq)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("SumValidBetAmount err req(%v) err(%v)", betAmountReq, err)
		return false, err
	}
	if betAmount.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("SumValidBetAmount err req(%v) err(%v)", betAmountReq, betAmount.BaseResp.Message)
		return false, errors.New(betAmount.BaseResp.Message)
	}
	if len(betAmount.List) == 0 {
		return false, nil
	}

	logx.WithContext(l.ctx).Infof("Cronjob VipLevelChange member %s ValidBet: %s", member.User.Account, betAmount.List[0].Amount)

	// 获取汇率
	exchangeRate := make(map[string]decimal.Decimal)
	currencyReq := &currency.ListManualExchangeRateRequest{
		Pagination:     &currency.Pagination{Page: 1, PageSize: 100},
		CompanyId:      company.User.Id,
		BaseCurrency:   company.User.DefaultCurrency,
		TargetCurrency: company.User.OpenCurrency,
	}
	currencyResp, err := l.svcCtx.RpcCli.CurrencyRpcClient().ListManualExchangeRate(l.ctx, currencyReq)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("ListVipLevel err req(%v) err(%v)", &currencyReq, err)
		return false, err
	}
	if currencyResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("ListVipLevel err req(%v) err(%v)", &currencyReq, currencyResp.BaseResp.Message)
		return false, errors.New(currencyResp.BaseResp.Message)
	}
	for _, v := range currencyResp.Info {
		exchangeRate[v.TargetCurrency] = decimal.RequireFromString(v.ExchangeRate)
	}

	// 获取累计充值
	totalDeposit := decimal.NewFromInt(0)
	now := time.Now().UnixMilli()

	for _, v := range company.User.OpenCurrency {
		depositReq := cashFlow.SumAmountForUserDepositRequest{
			UserId:          member.User.Id,
			Currency:        v,
			CreateTimeStart: vipLevel.VipMember.DowngradeAt,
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
		totalDeposit = totalDeposit.Add(decimal.RequireFromString(depositResp.Sum).Mul(exchangeRate[v]))
	}

	logx.WithContext(l.ctx).Infof("Cronjob VipLevelChange member %s totalDeposit: %s", member.User.Account, totalDeposit.String())

	if decimal.RequireFromString(betAmount.List[0].Amount).GreaterThanOrEqual(decimal.RequireFromString(nextLevelRequirement.CashFlowRequired)) &&
		totalDeposit.GreaterThanOrEqual(decimal.RequireFromString(nextLevelRequirement.TotalDeposit)) {
		logx.WithContext(l.ctx).Infof("Cronjob VipLevelChange for member %s level up to vipLevel %s", member.User.Account, nextLevel.VipLevel.VipType)
		createVipRewardReq := &userGroup.CreateVipRewardRequest{
			VipReward: &userGroup.VipReward{
				CompanyId:      company.User.Id,
				UserId:         member.User.Id,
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
		// 晋级
		vipMember := vipLevel.VipMember
		vipMember.CurrentLevelId = nextLevel.VipLevel.Id
		vipMember.LevelUpdatedAt = now
		vipMember.LevelMaintainAt = now
		if createVipRewardResp.BaseResp.Code != svcErr.SvcErrorExistRecord {
			vipMember.HighestVipType = nextLevel.VipLevel.VipType
		}
		if vipMember.Id == 0 {
			// 如果是从普通会员升级到Vip，需要新建VipMember记录
			vipMember.CompanyId = nextLevel.VipLevel.CompanyId
			vipMember.UserId = member.User.Id
			vipMember.AgentId = member.User.AgentId
			vipMember.AccountName = member.User.Account
			// 更改MemberExtra中IsVip的值
			err := l.changeIsVip(member, true)
			if err != nil {
				return false, err
			}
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
		vipLevel.VipMember = resp.VipMember
		return true, nil
	}
	return false, nil
}

func (l *vipLogic) changeIsVip(member *users.Member, isVip bool) error {

	m, err := l.svcCtx.RpcCli.UserRpcClient().GetUserInfoByUserId(l.ctx, &users.GetUserInfoByUserIdRequest{UserId: member.User.Id})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("GetUserInfoByUserId err req(%v) err(%v)", member.User.Id, err)
		return err
	}

	if m.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("GetUserInfoByUserId err req(%v) err(%v)", member.User.Id, err)
		return errors.New(m.BaseResp.Message)
	}

	putMemberBasicInfoReq := &users.PutMemberBasicInfoRequest{
		UserId:   m.User.Id,
		Gender:   m.MemberExtra.Gender,
		Birthday: m.MemberExtra.Birthday,
		NickName: m.User.NickName,
		IsVip:    isVip,
	}
	putMemberBasicInfoResp, err := l.svcCtx.RpcCli.UserRpcClient().PutMemberBasicInfo(l.ctx, putMemberBasicInfoReq)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("PutMemberBasicInfo err req(%v) err(%v)", putMemberBasicInfoReq, err)
		return err
	}
	if putMemberBasicInfoResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("PutMemberBasicInfo err req(%v) err(%v)", putMemberBasicInfoReq, err)
		return errors.New(putMemberBasicInfoResp.Message)
	}
	return nil
}

func (l *vipLogic) listAllMember(companyId int64) ([]*users.Member, error) {
	page := int64(1)
	res := make([]*users.Member, 0)
	for {
		members, pg, err := l.batchListMember(companyId, page, pageSize)
		if err != nil {
			logx.WithContext(l.ctx).Errorf("batchListMember failed: %v", err)
			return nil, err
		}
		res = append(res, members...)
		if pg.Total <= page*pageSize {
			break
		}
		page++
	}
	return res, nil
}

func (l *vipLogic) batchListMember(companyId int64, page, pageSize int64) ([]*users.Member, *users.Pagination, error) {
	members, err := l.svcCtx.RpcCli.UserRpcClient().ListAllMember(l.ctx, &users.ListAllMemberRequest{
		CompanyId: []int64{companyId},
		Pagination: &users.Pagination{
			Page:     page,
			PageSize: pageSize,
		},
	})

	if err != nil {
		return nil, nil, err
	}

	if members.BaseResp.Code != svcErr.Success {
		return nil, nil, errors.New(members.BaseResp.Message)
	}

	return members.Members, members.Pagination, nil
}
