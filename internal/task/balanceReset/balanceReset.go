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

	var userIds []int64
	for _, item := range memberIdsList.UserIds {
		userIds = append(userIds, item)
	}
	logx.WithContext(l.ctx).Infof("before range userIds, companyId=%v userIds=%+v", companyId, userIds)
	financeClient := l.svcCtx.RpcCli.FinanceRpcClient()
	if financeClient == nil {
		logx.WithContext(l.ctx).Infof("FinanceRpcClient Config error, companyId=%v userIds=%+v", companyId, userIds)
		return
	}

	// 遍历并执行信用余额重置
	for _, memberId := range userIds {
		// 批量重置信用模式的会员余额
		logx.WithContext(l.ctx).Infof("before ResetWalletBalance RPC, companyId=%v UserId=%v", companyId, memberId)
		_, err = financeClient.ResetWalletBalance(l.ctx, &finance.ResetWalletBalanceRequest{
			UserId:     memberId,
			Currency:   "",
			WalletType: int32(finance.WalletType_Cash),
		})
		if err != nil {
			logx.WithContext(l.ctx).Errorf("ResetWalletBalance RPC Error, Param memberId=%v, error=%v", memberId, err)
		}
		logx.WithContext(l.ctx).Infof("after ResetWalletBalance RPC Ok, companyId=%v UserId=%v", companyId, memberId)
	}

	logx.WithContext(l.ctx).Infof("ExecResetBalanceTask Process Ok, companyId=%v", companyId)
}
