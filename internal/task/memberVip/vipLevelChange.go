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

func (l *vipLogic) VipLevelChange() {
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
		// 获取公司Vip配置
		vipConfig, err := l.svcCtx.RpcCli.MemberVipRpcClient().ListVipConfig(l.ctx, &userGroup.ListVipConfigRequest{CompanyId: company.Company.User.Id})
		if err != nil {
			logx.WithContext(l.ctx).Errorf("ListVipConfig failed: %v", err)
			return
		}
		if vipConfig.BaseResp.Code != svcErr.Success {
			logx.WithContext(l.ctx).Errorf("ListVipConfig failed: %v", vipConfig.BaseResp.Message)
			return
		}
		// 获取公司所有会员
		members, err := l.svcCtx.RpcCli.UserRpcClient().GetAllMemberList(l.ctx, &users.GetAllMemberListRequest{
			UserSearch: &users.UserSearchRequest{CompanyId: company.Company.User.Id},
		})
		if err != nil {
			logx.WithContext(l.ctx).Errorf("GetAllMemberList failed: %v", err)
			return
		}
		if members.BaseResp.Code != svcErr.Success {
			logx.WithContext(l.ctx).Errorf("GetAllMemberList failed: %v", members.BaseResp.Message)
			return
		}
		// 遍历公司会员
		for _, member := range members.ElementList {
			// 获取会员Vip等级
			vipLevel, err := l.svcCtx.RpcCli.MemberVipRpcClient().GetMemberVip(l.ctx, &userGroup.GetMemberVipRequest{UserId: member.User.Id})
			if err != nil {
				logx.WithContext(l.ctx).Errorf("GetMemberVip failed: %v", err)
				return
			}
			if vipLevel.BaseResp.Code != svcErr.Success {
				logx.WithContext(l.ctx).Errorf("GetMemberVip failed: %v", vipLevel.BaseResp.Message)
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
			// 晋级验证
			if int(vipLevel.VipLevel.Level) >= len(vipConfig.VipLevelWithConfigs) {
				// 已达最高等级
				continue
			}
			err = l.levelPromotion(vipConfig, vipLevel, member, company)
			if err != nil {
				return
			}
		}
	}
}

func (l *vipLogic) levelRetention(vipConfig *userGroup.ListVipConfigResponse, vipLevel *userGroup.GetMemberVipResponse, member *users.MemberElementInfo) (bool, error) {
	vipLevelConfig := vipConfig.VipLevelWithConfigs[vipLevel.VipLevel.Level-1].VipLevelConfig
	startTimeStamp := vipLevel.VipMember.LevelUpdatedAt
	maintainPeriod := int64(vipLevelConfig.MaintainPeriod * 24 * 60 * 60 * 1000)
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
			logx.WithContext(l.ctx).Errorf("SumValidBetAmount failed: %v", err)
			return false, err
		}
		if betAmount.BaseResp.Code != svcErr.Success {
			logx.WithContext(l.ctx).Errorf("SumValidBetAmount failed: %v", betAmount.BaseResp.Message)
			return false, errors.New(betAmount.BaseResp.Message)
		}
		vipMember := vipLevel.VipMember
		vipMember.LevelMaintainAt = now
		if betAmount.List[0].Amount < vipLevelConfig.MaintainCashFlow {
			// 保级周期内流水不满足保级流水，降级
			vipMember.LevelUpdatedAt = now
			vipMember.DowngradeAt = now
			if vipLevel.VipLevel.Level == 1 {
				vipMember.CurrentLevelId = 0
			} else {
				vipMember.CurrentLevelId = vipConfig.VipLevelWithConfigs[vipLevel.VipLevel.Level-2].VipLevel.Id
			}
			resp, err := l.svcCtx.RpcCli.MemberVipRpcClient().SaveVipMember(l.ctx, &userGroup.SaveVipMemberRequest{VipMember: vipMember})
			if err != nil {
				logx.WithContext(l.ctx).Errorf("SaveVipMember failed: %v", err)
				return false, err
			}
			if resp.BaseResp.Code != svcErr.Success {
				logx.WithContext(l.ctx).Errorf("SaveVipMember failed: %v", resp.BaseResp.Message)
				return false, errors.New(resp.BaseResp.Message)
			}
			return false, nil
		}
		resp, err := l.svcCtx.RpcCli.MemberVipRpcClient().SaveVipMember(l.ctx, &userGroup.SaveVipMemberRequest{VipMember: vipMember})
		if err != nil {
			logx.WithContext(l.ctx).Errorf("SaveVipMember failed: %v", err)
			return false, err
		}
		if resp.BaseResp.Code != svcErr.Success {
			logx.WithContext(l.ctx).Errorf("SaveVipMember failed: %v", resp.BaseResp.Message)
			return false, errors.New(resp.BaseResp.Message)
		}
		return true, nil
	}
	return true, nil
}

func (l *vipLogic) levelPromotion(vipConfig *userGroup.ListVipConfigResponse, vipLevel *userGroup.GetMemberVipResponse, member *users.MemberElementInfo, company *users.CompanyElementInfo) error {
	nextLevel := vipConfig.VipLevelWithConfigs[vipLevel.VipLevel.Level]
	nextLevelRequirement := nextLevel.VipLevelConfig

	// 获取累计流水
	betAmountReq := &games.SumValidBetAmountRequest{
		UserList: []*games.BetUserList{
			{
				UserId:         member.User.Id,
				StartTimeStamp: vipLevel.VipMember.DowngradeAt,
				EndTimeStamp:   time.Now().UnixMilli(),
			},
		},
	}
	betAmount, err := l.svcCtx.RpcCli.GamesRpcClient().SumValidBetAmount(l.ctx, betAmountReq)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("SumValidBetAmount failed: %v", err)
		return err
	}
	if betAmount.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("SumValidBetAmount failed: %v", betAmount.BaseResp.Message)
		return errors.New(betAmount.BaseResp.Message)
	}

	// 获取汇率
	exchangeRate := make(map[string]decimal.Decimal)
	currencyReq := &currency.ListManualExchangeRateRequest{
		Pagination:     &currency.Pagination{Page: 1, PageSize: 100},
		CompanyId:      company.Company.User.Id,
		BaseCurrency:   company.Company.User.DefaultCurrency,
		TargetCurrency: company.Company.User.OpenCurrency,
	}
	currencyResp, err := l.svcCtx.RpcCli.CurrencyRpcClient().ListManualExchangeRate(l.ctx, currencyReq)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("ListVipLevel err req(%v) err(%v)", &currencyReq, err)
		return err
	}
	if currencyResp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Infof("ListVipLevel resp(%v)", currencyResp.BaseResp.Message)
		return errors.New(currencyResp.BaseResp.Message)
	}
	for _, v := range currencyResp.Info {
		exchangeRate[v.TargetCurrency] = decimal.RequireFromString(v.ExchangeRate)
	}

	// 获取累计充值
	totalDeposit := decimal.NewFromInt(0)
	now := time.Now().UnixMilli()

	for _, v := range company.Company.User.OpenCurrency {
		depositReq := cashFlow.SumAmountForUserDepositRequest{
			UserId:          member.User.Id,
			Currency:        v,
			CreateTimeStart: vipLevel.VipMember.DowngradeAt,
			CreateTimeEnd:   now,
		}
		depositResp, err := l.svcCtx.RpcCli.CashFlowRpcClient().SumAmountForUserDeposit(l.ctx, &depositReq)
		if err != nil {
			logx.WithContext(l.ctx).Errorf("SumAmountForUserDeposit err req(%v) err(%v)", &depositReq, err)
			return err
		}
		if depositResp.BaseResp.Code != svcErr.Success {
			logx.WithContext(l.ctx).Infof("SumAmountForUserDeposit resp(%v)", depositResp.BaseResp.Message)
			return errors.New(depositResp.BaseResp.Message)
		}
		totalDeposit.Add(decimal.RequireFromString(depositResp.Sum).Mul(exchangeRate[v]))
	}

	if decimal.RequireFromString(betAmount.List[0].Amount).GreaterThanOrEqual(decimal.RequireFromString(nextLevelRequirement.CashFlowRequired)) &&
		totalDeposit.GreaterThanOrEqual(decimal.RequireFromString(nextLevelRequirement.TotalDeposit)) {
		// 晋级
		vipMember := vipLevel.VipMember
		vipMember.CurrentLevelId = nextLevel.VipLevel.Id
		vipMember.LevelUpdatedAt = now
		vipMember.LevelMaintainAt = now
		if vipLevel.VipMember.CurrentLevelId == vipLevel.VipMember.HighestLevelId {
			vipMember.HighestLevelId = nextLevel.VipLevel.Id
			// 派发晋级奖金
			createVipRewardReq := &userGroup.CreateVipRewardRequest{
				VipReward: &userGroup.VipReward{
					CompanyId:      company.Company.User.Id,
					UserId:         member.User.Id,
					Level:          nextLevel.VipLevel.Level,
					VipLevelConfig: nextLevelRequirement,
				},
			}
			createVipRewardResp, err := l.svcCtx.RpcCli.MemberVipRpcClient().CreateVipReward(l.ctx, createVipRewardReq)
			if err != nil {
				logx.WithContext(l.ctx).Errorf("CreateVipReward err req(%v) err(%v)", &createVipRewardReq, err)
				return err
			}
			if createVipRewardResp.BaseResp.Code != svcErr.Success {
				logx.WithContext(l.ctx).Infof("CreateVipReward resp(%v)", createVipRewardResp.BaseResp.Message)
				return errors.New(createVipRewardResp.BaseResp.Message)
			}
		}
		resp, err := l.svcCtx.RpcCli.MemberVipRpcClient().SaveVipMember(l.ctx, &userGroup.SaveVipMemberRequest{VipMember: vipMember})
		if err != nil {
			logx.WithContext(l.ctx).Errorf("SaveVipMember failed: %v", err)
			return err
		}
		if resp.BaseResp.Code != svcErr.Success {
			logx.WithContext(l.ctx).Errorf("SaveVipMember failed: %v", resp.BaseResp.Message)
			return errors.New(resp.BaseResp.Message)
		}
	}
	return nil
}
