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

func (l *Logic) ListCreditCompanyElementInfo() []*users.CompanyElementInfo {
	// 1. 获取全平台公司列表
	companies, err := l.svcCtx.RpcCli.UserRpcClient().GetCompanyList(l.ctx, &users.GetCompanyListRequest{})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("ListCreditCompanyElementInfo failed: %v", err)
		return nil
	}
	if companies.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Infof("ListCreditCompanyElementInfo MsgCode error, Msg: %v", companies.BaseResp.Message)
		return nil
	}

	resCreditCompany := make([]*users.CompanyElementInfo, 0)
	for _, item := range companies.ElementList {
		if item.Company.User.CompanyMode == int32(users.CompanyMode_Credit) {
			resCreditCompany = append(resCreditCompany, item)
		}
	}
	logx.WithContext(l.ctx).Infof("ListCreditCompanyElementInfo len(resCreditCompany)=%v", len(resCreditCompany))
	return resCreditCompany
}

func (l *Logic) ExecResetBalanceTask(companyId int64) {
	if companyId <= 0 {
		logx.WithContext(l.ctx).Errorf("ExecResetBalanceTask Check Param Error")
		return
	}
	logx.WithContext(l.ctx).Infof("ExecResetBalanceTask Check Param Ok, companyId=%v", companyId)

	memberIdsList, err := l.svcCtx.RpcCli.UserRpcClient().ListCreditMemberIdsByCompany(l.ctx, &users.ListCreditMemberIdsByCompanyRequest{CompanyId: companyId})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("ExecResetBalanceTask rpc ListCreditMemberIdsByCompany, companyId=%v, err=%v", companyId, err)
		return
	}
	if len(memberIdsList.UserIds) <= 0 {
		logx.WithContext(l.ctx).Errorf("ExecResetBalanceTask ListCreditMemberIdsByCompany, companyId=%v, len(memberIdsList.UserIds)<=0", companyId)
		return
	}
	logx.WithContext(l.ctx).Infof("ExecResetBalanceTask ListCreditMemberIdsByCompany, companyId=%v,UserIds=%v", companyId, memberIdsList.UserIds)

	// 批量获取钱包列表
	resWalletInfo, err := l.svcCtx.RpcCli.FinanceRpcClient().BatchListUserWallet(l.ctx, &finance.BatchListUserWalletRequest{
		UserIdList: memberIdsList.UserIds,
		Currency:   "",
	})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("ExecResetBalanceTask rpc BatchListUserWallet, UserIdList=%v, err=%v", memberIdsList.UserIds, err)
		return
	}
	logx.WithContext(l.ctx).Infof("ExecResetBalanceTask rpc BatchListUserWallet, len(resWalletInfo.WalletList)=%v", len(resWalletInfo.WalletList))

	// 重置信用模式的会员余额
	for _, wallet := range resWalletInfo.WalletList {
		if (wallet.QuotaMode != finance.WalletQuotaMode_QuotaMode_Credit) || (!wallet.IsCredit) || (wallet.Type != finance.WalletType_Cash) {
			continue
		}
		logx.WithContext(l.ctx).Infof("ExecResetBalanceTask before rpc ResetWalletBalance, UserId=%v, Currency=%v, WalletType=%v", wallet.UserId, wallet.Currency, wallet.Type)
		_, err = l.svcCtx.RpcCli.FinanceRpcClient().ResetWalletBalance(l.ctx, &finance.ResetWalletBalanceRequest{
			UserId:     wallet.UserId,
			Currency:   wallet.Currency,
			WalletType: int32(finance.WalletType_Cash),
		})
		if err != nil {
			logx.WithContext(l.ctx).Errorf("ExecResetBalanceTask rpc ResetWalletBalance failed, Param UserId=%v, Currency=%v, WalletType=%v, error=%v",
				wallet.UserId, wallet.Currency, wallet.Type, err)
			return
		}
		logx.WithContext(l.ctx).Infof("ExecResetBalanceTask after rpc ResetWalletBalance, UserId=%v, Currency=%v, WalletType=%v", wallet.UserId, wallet.Currency, wallet.Type)
	}
}
