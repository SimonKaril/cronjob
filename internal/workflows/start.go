package workflows

import (
	"context"

	"github.com/zeromicro/go-zero/core/logx"

	"git.168tzi.com/cash/common/protocol/system"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/common/utils"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"git.168tzi.com/cash/cronjob/internal/workflows/agent"
	"git.168tzi.com/cash/cronjob/internal/workflows/balanceReset"
	"git.168tzi.com/cash/cronjob/internal/workflows/bankType"
	"git.168tzi.com/cash/cronjob/internal/workflows/clearGuest"
	"git.168tzi.com/cash/cronjob/internal/workflows/memberVip"
	"git.168tzi.com/cash/cronjob/internal/workflows/usersRebate"
)

func MemberVipTask(ctx *svc.ServiceContext) {

	l := memberVip.NewVipLogic(ctx)

	timezones := utils.AvailableTimezone
	timezonesResp, err := ctx.RpcCli.SystemRpcClient().ListTimezoneInfo(context.TODO(), &system.ListTimezoneInfoRequest{})
	if err != nil {
		logx.Severef("MemberVipTask ListTimezoneInfo error!  err(%+v)", err)
		panic(err)
	}
	if timezonesResp.BaseResp.Code != svcErr.Success {
		logx.Severef("MemberVipTask ListTimezoneInfo code error!  timezonesResp.BaseResp(%+v)", timezonesResp.BaseResp)
		panic(err)
	}
	if len(timezonesResp.ListTimezoneInfo) > 0 {
		timezones = make(map[string]struct{}, len(timezonesResp.ListTimezoneInfo))
		for _, timezone := range timezonesResp.ListTimezoneInfo {
			timezones[timezone.Timezone] = struct{}{}
		}
	}

	// 时区相关的任务
	for tz := range timezones {
		// 会员晋级保级降级任务(每天凌晨12点)
		err := l.StartVipLevelChangeWorkflow(tz)
		if err != nil {
			logx.Severef("add timezone workflows error: %v", err)
			panic(err)
		}
	}

	// 返现派发任务(每10分钟)
	if err := l.StartCashbackWorkflow(); err != nil {
		logx.Severef("add cashback workflows error: %v", err)
		panic(err)
	}

	// 晋级彩金派发任务(每10分钟)
	if err := l.StartVipPromotionWorkflow(); err != nil {
		logx.Severef("add promotion bonus workflows error: %v", err)
		panic(err)
	}
}

func AgentTask(ctx *svc.ServiceContext) {
	timezones := utils.AvailableTimezone
	timezonesResp, err := ctx.RpcCli.SystemRpcClient().ListTimezoneInfo(context.TODO(), &system.ListTimezoneInfoRequest{})
	if err != nil {
		logx.Severef("AgentTask ListTimezoneInfo error!  err(%+v)", err)
		panic(err)
	}
	if timezonesResp.BaseResp.Code != svcErr.Success {
		logx.Severef("AgentTask ListTimezoneInfo code error!  timezonesResp.BaseResp(%+v)", timezonesResp.BaseResp)
		panic(err)
	}
	if len(timezonesResp.ListTimezoneInfo) > 0 {
		timezones = make(map[string]struct{}, len(timezonesResp.ListTimezoneInfo))
		for _, timezone := range timezonesResp.ListTimezoneInfo {
			timezones[timezone.Timezone] = struct{}{}
		}
	}

	l := agent.NewAgentCommission(ctx)
	for tz := range timezones {
		if err := l.StartAgentCommissionRebateWorkflow(tz); err != nil {
			logx.Severef("add commission workflows error: %v", err)
			panic(err)
		}
	}
}

func BalanceResetTask(ctx *svc.ServiceContext) {
	l := balanceReset.NewBalanceResetLogic(ctx)
	// 开启重置用户信用余额
	if err := l.StartResetBalanceTask(ctx); err != nil {
		logx.Severef("StartResetBalanceTask occur error: %v", err)
		panic(err)
	}
}

func UsersRebateTask(ctx *svc.ServiceContext) {
	l := usersRebate.NewUsersRebateLogic(ctx)
	// 开启重置用户信用余额
	if err := l.StartUsersRebateTask(ctx); err != nil {
		logx.Severef("StartUsersRebateTask occur error: %v", err)
		panic(err)
	}
}

func ClearGuestTask(ctx *svc.ServiceContext) {
	l := clearGuest.NewGuestLogic(ctx)
	if err := l.StartClearGuestWorkflow(); err != nil {
		logx.Severef("StartClearGuestWorkflow occur error: %v", err)
		panic(err)
	}
}

func BankTypeTask(ctx *svc.ServiceContext) {
	l := bankType.NewLogic(ctx)
	for tz := range utils.AvailableTimezone {
		if err := l.StartAutoClassifyWorkflow(tz); err != nil {
			logx.Severef("StartAutoClassifyWorkflow occur error: %v", err)
			panic(err)
		}
	}
}
