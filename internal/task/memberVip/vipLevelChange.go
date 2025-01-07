package memberVip

import (
	"time"

	"git.168tzi.com/cash/common/protocol/games"
	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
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
						return
					}
					if betAmount.BaseResp.Code != svcErr.Success {
						logx.WithContext(l.ctx).Errorf("SumValidBetAmount failed: %v", betAmount.BaseResp.Message)
						return
					}

					vipMember := vipLevel.VipMember
					vipMember.LevelMaintainAt = now
					if betAmount.List[0].Amount < vipLevelConfig.MaintainCashFlow {
						// 保级周期内流水不满足保级流水，降级
						vipMember.LevelUpdatedAt = now
						if vipLevel.VipLevel.Level == 1 {
							vipMember.CurrentLevelId = 0
						} else {
							vipMember.CurrentLevelId = vipConfig.VipLevelWithConfigs[vipLevel.VipLevel.Level-2].VipLevel.Id
						}
						resp, err := l.svcCtx.RpcCli.MemberVipRpcClient().SaveVipMember(l.ctx, &userGroup.SaveVipMemberRequest{VipMember: vipMember})
						if err != nil {
							logx.WithContext(l.ctx).Errorf("SaveVipMember failed: %v", err)
							return
						}
						if resp.BaseResp.Code != svcErr.Success {
							logx.WithContext(l.ctx).Errorf("SaveVipMember failed: %v", resp.BaseResp.Message)
							return
						}
						continue
					}
					resp, err := l.svcCtx.RpcCli.MemberVipRpcClient().SaveVipMember(l.ctx, &userGroup.SaveVipMemberRequest{VipMember: vipMember})
					if err != nil {
						logx.WithContext(l.ctx).Errorf("SaveVipMember failed: %v", err)
						return
					}
					if resp.BaseResp.Code != svcErr.Success {
						logx.WithContext(l.ctx).Errorf("SaveVipMember failed: %v", resp.BaseResp.Message)
						return
					}
				}
			}
			// 晋级验证
			// nextLevelRequirement := vipConfig.VipLevelWithConfigs[vipLevel.VipLevel.Level].VipLevelConfig
		}
	}
}
