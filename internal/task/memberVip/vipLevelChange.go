package memberVip

import (
	"time"

	"git.168tzi.com/cash/common/protocol/games"
	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"github.com/zeromicro/go-zero/core/logx"
)

func (l *vipLogic) VipLevelChange(ctx *svc.ServiceContext) {

	// 1. 获取全平台公司列表
	companies, err := ctx.RpcCli.UserRpcClient().GetCompanyList(l.ctx, &users.GetCompanyListRequest{})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("GetCompanyList failed: %v", err)
		return
	}

	if companies.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("GetCompanyList failed: %v", companies.BaseResp.Message)
		return
	}

	for _, company := range companies.ElementList {
		// 2. 获取公司Vip配置
		vipConfig, err := l.svcCtx.RpcCli.MemberVipRpcClient().ListVipConfig(l.ctx, &userGroup.ListVipConfigRequest{CompanyId: company.Company.User.Id})
		if err != nil {
			logx.WithContext(l.ctx).Errorf("ListVipConfig failed: %v", err)
			return
		}

		if vipConfig.BaseResp.Code != svcErr.Success {
			logx.WithContext(l.ctx).Errorf("ListVipConfig failed: %v", companies.BaseResp.Message)
			return
		}

		// 3. 获取公司所有会员
		members, err := l.svcCtx.RpcCli.UserRpcClient().GetAllMemberList(l.ctx, &users.GetAllMemberListRequest{
			UserSearch: &users.UserSearchRequest{CompanyId: company.Company.User.Id},
		})

		if err != nil {
			logx.WithContext(l.ctx).Errorf("GetAllMemberList failed: %v", err)
			return
		}

		if members.BaseResp.Code != svcErr.Success {
			logx.WithContext(l.ctx).Errorf("GetAllMemberList failed: %v", companies.BaseResp.Message)
			return
		}

		for _, member := range members.ElementList {
			vipLevel, err := l.svcCtx.RpcCli.MemberVipRpcClient().GetMemberVip(l.ctx, &userGroup.GetMemberVipRequest{UserId: member.User.Id})

			if err != nil {
				logx.WithContext(l.ctx).Errorf("GetMemberVip failed: %v", err)
				return
			}

			if vipLevel.BaseResp.Code != svcErr.Success {
				logx.WithContext(l.ctx).Errorf("GetMemberVip failed: %v", companies.BaseResp.Message)
				return
			}

			if vipLevel.VipLevel.Level != 0 {
				vipLevelConfig := vipConfig.VipLevelWithConfigs[vipLevel.VipLevel.Level-1].VipLevelConfig
				startTimeStamp := vipLevel.VipMember.LevelUpdatedAt
				if (time.Now().UnixMilli() - startTimeStamp) > int64(vipLevelConfig.MaintainPeriod*24*60*60*1000) {
					endTimeStamp := startTimeStamp + int64(vipLevelConfig.MaintainPeriod*24*60*60*1000)
					betAmountReq := &games.SumValidBetAmountRequest{
						UserList: []*games.BetUserList{
							&games.BetUserList{
								UserId:         member.User.Id,
								StartTimeStamp: startTimeStamp,
								EndTimeStamp:   endTimeStamp,
							},
						},
					}
					betAmount, err := l.svcCtx.RpcCli.GamesRpcClient().SumValidBetAmount(l.ctx, betAmountReq)

					if err != nil {
						logx.WithContext(l.ctx).Errorf("SumValidBetAmount failed: %v", err)
						return
					}

					if betAmount.BaseResp.Code != svcErr.Success {
						logx.WithContext(l.ctx).Errorf("SumValidBetAmount failed: %v", companies.BaseResp.Message)
						return
					}

					if betAmount.List[0].Amount < vipLevelConfig.MaintainCashFlow {
						// 降级逻辑
						continue
					}

					// 更新保级时间
				}

			}

			// 晋级验证

		}
	}
}
