package agent

import (
	"context"
	"errors"

	"git.168tzi.com/cash/common/protocol/userGroup"
	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/common/svcErr"
	"github.com/zeromicro/go-zero/core/logx"
)

func (l *agentLogic) fetchAgentCommissionReportPushInfo(ctx context.Context, commissionDateMilli int64, page, pageSize int64, companyId int64) (*userGroup.ListAgentCommissionReportPushInfoResponse, error) {
	resp, err := l.svcCtx.RpcCli.AgentCommissionRpcClient().ListAgentCommissionReportPushInfo(l.ctx, &userGroup.ListAgentCommissionReportPushInfoRequest{
		CommissionDate: commissionDateMilli,
		Pagination: &userGroup.Pagination{
			Page:     page,
			PageSize: pageSize,
			Total:    0,
		},
		CompanyId: companyId,
	})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("fetchAgentCommissionReportPushInfo rpc error: %s, commissionDate: %v", err.Error(), commissionDateMilli)
		return nil, err
	}
	if resp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("fetchAgentCommissionReportPushInfo rpc code error: %s, commissionDate: %v", resp.BaseResp.Message, commissionDateMilli)
		return nil, errors.New(resp.BaseResp.Message)
	}
	return resp, nil
}

func (l *agentLogic) fetchAgentLevelsCommissionRebateSetting(ctx context.Context, companyId int64) ([]*userGroup.AgentLevelsCommissionRebateSetting, error) {
	resp, err := l.svcCtx.RpcCli.AgentCommissionRpcClient().ListAgentLevelsCommissionRebateSetting(l.ctx, &userGroup.ListAgentLevelsCommissionRebateSettingRequest{
		CompanyId: companyId,
		Pagination: &userGroup.Pagination{
			Page:     1,
			PageSize: 2000,
		},
		Currency: "",
	})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("fetchAgentLevelsCommissionRebateSetting rpc error: %s", err.Error())
		return nil, err
	}
	if resp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("fetchAgentLevelsCommissionRebateSetting rpc code error, BaseResp: %+v", resp.BaseResp)
		return nil, errors.New(resp.BaseResp.Message)
	}
	return resp.List, nil
}

func (l *agentLogic) fetchAgentCommissionRebateSetting(ctx context.Context, companyId int64) ([]*userGroup.AgentCommissionRebateSetting, error) {
	resp, err := l.svcCtx.RpcCli.AgentCommissionRpcClient().ListAgentCommissionRebateSetting(l.ctx, &userGroup.ListAgentCommissionRebateSettingRequest{
		CompanyId: companyId,
		Pagination: &userGroup.Pagination{
			Page:     1,
			PageSize: 1000,
		},
	})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("fetchAgentCommissionRebateSetting rpc error: %s, companyId: %v", err.Error(), companyId)
		return nil, err
	}
	if resp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("fetchAgentCommissionRebateSetting rpc code error, BaseResp: %+v, companyId: %v", resp.BaseResp, companyId)
		return nil, errors.New(resp.BaseResp.Message)
	}
	return resp.List, nil
}

func (l *agentLogic) fetchUserInfoByUserId(ctx context.Context, userId int64) (*users.User, error) {
	resp, err := l.svcCtx.RpcCli.UserRpcClient().GetUserInfoByUserId(l.ctx, &users.GetUserInfoByUserIdRequest{UserId: userId})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("fetchUserInfoByUserId rpc error, err: %v, userId: %v", err, userId)
		return nil, err
	}
	if resp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("fetchUserInfoByUserId code error, resp: %+v, userId: %v", resp.BaseResp, userId)
		return nil, errors.New(resp.BaseResp.Message)
	}
	return resp.User, nil
}

func (l *agentLogic) generateAgentCommissionRebatesInfo(
	ctx context.Context,
	exchangeRates []*userGroup.ExchageRate,
	settings []*userGroup.AgentLevelsCommissionRebateSetting,
	rebateSettings []*userGroup.AgentCommissionRebateSetting,
	activeNumberSetting *userGroup.ActiveNumberSetting,
	rebatesTotal []*userGroup.AgentCommissionRebateProductTotal,
	extraCommissionDetails []*userGroup.ExtraCommissionDetail,
) error {
	resp, err := l.svcCtx.RpcCli.AgentCommissionRpcClient().GenerateAgentCommissionRebatesInfo(l.ctx, &userGroup.GenerateAgentCommissionRebatesInfoRequest{
		Extra: &userGroup.GenerateAgentCommissionRebatesInfoRequestExtra{
			ExchageRates:                   exchangeRates,
			AgentExtraCommissionSettings:   settings,
			AgentCommissionRebatesSettings: rebateSettings,
			ActiveNumberSetting:            activeNumberSetting,
		},
		RebatesTotal:           rebatesTotal,
		ExtraCommissionDetails: extraCommissionDetails,
	})
	if err != nil {
		logx.WithContext(l.ctx).Errorf("generateAgentCommissionRebatesInfo fail to insert rebate info, error: %v", err)
		return err
	}
	if resp.BaseResp.Code != svcErr.Success {
		logx.WithContext(l.ctx).Errorf("generateAgentCommissionRebatesInfo code error, BaseResp: %+v", resp.BaseResp)
		return errors.New(resp.BaseResp.Message)
	}
	logx.WithContext(l.ctx).Info("generateAgentCommissionRebatesInfo successful")
	return nil
}
