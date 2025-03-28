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
	if company == nil || company.Company.User.CompanyId <= 0 {
		logx.WithContext(l.ctx).Errorf("ExecResetBalanceTask Check Param Error")
		return
	}
	logx.WithContext(l.ctx).Infof("ExecResetBalanceTask Check Param Ok, companyId=%v", company.Company.User.CompanyId)

	memberIdsList, err := l.svcCtx.RpcCli.UserRpcClient().ListCreditMemberIdsByCompany(l.ctx, &users.ListCreditMemberIdsByCompanyRequest{CompanyId: company.Company.User.CompanyId})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("ExecResetBalanceTask rpc ListCreditMemberIdsByCompany, companyId=%v, err=%v", company.Company.User.CompanyId, err)
		return
	}

	// 批量获取钱包列表
	List, err := l.svcCtx.RpcCli.FinanceRpcClient().BatchListUserWallet(l.ctx, &finance.BatchListUserWalletRequest{
		UserIdList: memberIdsList.UserIds,
		Currency:   "",
	})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("ExecResetBalanceTask rpc BatchListUserWallet, UserIdList=%v, err=%v", memberIdsList.UserIds, err)
		return
	}

	// 重置信用模式的会员余额
	logx.WithContext(l.ctx).Infof("ExecResetBalanceTask rpc BatchListUserWallet, len(WalletList)=%v", len(List.WalletList))
	for _, wallet := range List.WalletList {
		if (wallet.QuotaMode != finance.WalletQuotaMode_QuotaMode_Credit) || (!wallet.IsCredit) || (wallet.Type != finance.WalletType_Cash) {
			continue
		}
		logx.WithContext(l.ctx).Infof("ExecResetBalanceTask List.WalletList, UserId=%v, Currency=%v, WalletType=%v", wallet.UserId, wallet.Currency, wallet.Type)

		_, err = l.svcCtx.RpcCli.FinanceRpcClient().ResetWalletBalance(l.ctx, &finance.ResetWalletBalanceRequest{
			UserId:     wallet.UserId,
			Currency:   wallet.Currency,
			WalletType: int32(finance.WalletType_Cash),
		})
		if err != nil {
			logx.WithContext(l.ctx).Errorf("ExecResetBalanceTask rpc ResetWalletBalance[UserId=%v, Currency=%v, WalletType=%v] failed, error=%v",
				wallet.UserId, wallet.Currency, wallet.Type, err)
			return
		}
	}
}
