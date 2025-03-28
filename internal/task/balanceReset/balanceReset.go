package balanceReset

import (
	"context"
	"git.168tzi.com/cash/common/protocol/finance"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/common/trace"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"github.com/zeromicro/go-zero/core/logx"
)

type Logic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

func NewBalanceResetLogic(svcCtx *svc.ServiceContext) *Logic {
	return &Logic{
		ctx:    trace.RecreateTraceContext(context.Background(), trace.Params{}),
		svcCtx: svcCtx,
	}
}

func (l *Logic) ListCompanyElementInfo() []*users.CompanyElementInfo {
	// 1. 获取全平台公司列表
	companies, err := l.svcCtx.RpcCli.UserRpcClient().GetCompanyList(l.ctx, &users.GetCompanyListRequest{})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("ListCompanyElementInfo failed: %v", err)
		return nil
	}

	if companies.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Infof("ListCompanyElementInfo MsgCode error, Msg: %v", companies.BaseResp.Message)
		return nil
	}
	logx.WithContext(l.ctx).Infof("ListCompanyElementInfo company count=%v", len(companies.ElementList))

	return companies.ElementList
}

func (l *Logic) ExecResetBalanceTask(company *users.CompanyElementInfo) {
	var compIdList []int64
	compIdList = append(compIdList, company.Company.CompanyExtra.Id)
	logx.WithContext(l.ctx).Infof("ExecResetBalanceTask companyId=%v", company.Company.CompanyExtra.Id)

	memberList, err := l.svcCtx.RpcCli.UserRpcClient().ListAllMember(l.ctx, &users.ListAllMemberRequest{CompanyId: compIdList})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("ExecResetBalanceTask rpc ListAllMember, companyId=%v, err=%v", company.Company.CompanyExtra.Id, err)
		return
	}

	// 重置信用模式的会员余额
	for _, member := range memberList.Members {
		if member.User.CompanyMode != int32(users.CompanyMode_Credit) {
			continue
		}
		// 获取钱包
		List, err := l.svcCtx.RpcCli.FinanceRpcClient().ListUserWallet(l.ctx, &finance.ListUserWalletRequest{
			UserId:   member.User.Id,
			Currency: "",
			Type:     finance.WalletType_Cash,
		})
		logx.WithContext(l.ctx).Infof("ExecResetBalanceTask rpc ListUserWallet, len(list)=%v", len(List.WalletList))

		for _, wallet := range List.WalletList {
			if wallet.QuotaMode != finance.WalletQuotaMode_QuotaMode_Credit {
				continue
			}
			if !wallet.IsCredit {
				continue
			}
			logx.WithContext(l.ctx).Infof("ExecResetBalanceTask rpc Reset CashWallet Balance, UserId=%v, Currency=%v, WalletType=%v",
				member.User.Id, wallet.Currency, wallet.Type)

			_, err = l.svcCtx.RpcCli.FinanceRpcClient().ResetWalletBalance(l.ctx, &finance.ResetWalletBalanceRequest{
				UserId:     member.User.Id,
				Currency:   wallet.Currency,
				WalletType: int32(finance.WalletType_Cash),
			})
			if err != nil {
				logx.WithContext(l.ctx).Errorf("ExecResetBalanceTask rpc Reset CashWallet Balance[UserId=%v, Currency=%v, WalletType=%v] failed, error=%v",
					member.User.Id, wallet.Currency, wallet.Type, err)
				return
			}
		}
	}
}
