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

	companyIds := make([]int64, 0)
	resCreditCompany := make([]*users.CompanyElementInfo, 0)
	for _, item := range companies.ElementList {
		if item.Company.User.CompanyMode == int32(users.CompanyMode_Credit) {
			resCreditCompany = append(resCreditCompany, item)
			companyIds = append(companyIds, item.Company.User.CompanyId)
		}
	}
	logx.WithContext(l.ctx).Infof("ListCreditCompanyElementInfo companyIds=%v", companyIds)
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
		logx.WithContext(l.ctx).Errorf("ListCreditMemberIdsByCompany: companyId=%v, err=%v", companyId, err)
		return
	}
	if len(memberIdsList.UserIds) <= 0 {
		logx.WithContext(l.ctx).Errorf("ListCreditMemberIdsByCompany: companyId=%v, len(memberIdsList.UserIds)<=0", companyId)
		return
	}
	logx.WithContext(l.ctx).Infof("ListCreditMemberIdsByCompany: companyId=%v,UserIds=%v", companyId, memberIdsList.UserIds)

	// 遍历并执行信用余额重置
	for _, memberId := range memberIdsList.UserIds {
		wallets, err := l.svcCtx.RpcCli.FinanceRpcClient().ListUserWallet(l.ctx, &finance.ListUserWalletRequest{
			UserId:   memberId,
			Currency: "",
			Type:     finance.WalletType_Cash,
			GameId:   0,
		})
		if err != nil {
			logx.WithContext(l.ctx).Errorf("ListUserWallet: memberId=%v, err=%v", memberId, err)
			return
		}

		if len(wallets.WalletList) <= 0 {
			logx.WithContext(l.ctx).Errorf("ListUserWallet:len(wallets.WalletList)=0 error")
			continue
		}
		// 重置信用模式的会员余额
		for _, wallet := range wallets.WalletList {
			logx.WithContext(l.ctx).Infof("ExecResetBalanceTask wallet.QuotaMode=%v, wallet.IsCredit=%v, wallet.Id=%v", wallet.QuotaMode, wallet.IsCredit, wallet.UserId, wallet.Id)
			if (wallet.QuotaMode != finance.WalletQuotaMode_QuotaMode_Credit) || (!wallet.IsCredit) {
				continue
			}
			_, err = l.svcCtx.RpcCli.FinanceRpcClient().ResetWalletBalance(l.ctx, &finance.ResetWalletBalanceRequest{
				UserId:     wallet.UserId,
				Currency:   wallet.Currency,
				WalletType: int32(finance.WalletType_Cash),
			})
			if err != nil {
				logx.WithContext(l.ctx).Errorf("ResetWalletBalance failed, Param UserId=%v, Currency=%v, WalletId=%v, error=%v",
					wallet.UserId, wallet.Currency, wallet.Id, err)
				return
			}
			logx.WithContext(l.ctx).Infof("ResetWalletBalance Ok, UserId=%v, Currency=%v, WalletId=%v", wallet.UserId, wallet.Currency, wallet.Id)
		}
	}
}
