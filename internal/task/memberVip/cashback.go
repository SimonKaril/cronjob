package memberVip

import (
	"context"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/common/trace"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"github.com/zeromicro/go-zero/core/logx"
)

func CashbackDistribution(ctx *svc.ServiceContext, timezone string) {
	traceCtx := trace.RecreateTraceContext(context.Background(), trace.Params{})

	// 1. 获取符合时区的公司
	companies, err := ctx.RpcCli.UserRpcClient().GetCompanyList(traceCtx, &users.GetCompanyListRequest{})
	if err != nil {
		logx.WithContext(traceCtx).Errorf("GetCompanyList failed: %v", err)
		return
	}
	if companies.BaseResp.Code != svcErr.Success {
		logx.WithContext(traceCtx).Infof("GetCompanyList failed: %v", companies.BaseResp.Message)
		return
	}
	companyIds := make([]int64, 0)
	for _, company := range companies.ElementList {
		if company.Company.CompanyExtra.Timezone == timezone {
			companyIds = append(companyIds, company.Company.User.Id)
		}
	}

}
