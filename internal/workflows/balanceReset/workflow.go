package balanceReset

import (
	"context"
	"git.168tzi.com/cash/common/protocol/users"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"time"
)

func ListCreditCompanyElementInfoActivity(ctx context.Context) ([]*users.CompanyElementInfo, error) {
	return nil, nil
}

func ListCreditMemberIdsByCompanyActivity(ctx context.Context, companyId int64) ([]int64, error) {
	return nil, nil
}

func ResetMemberWalletBalanceActivity(ctx context.Context, userId int64) error {
	return nil
}

func ResetWorkflowForCompany(ctx workflow.Context, company *users.CompanyElementInfo) (string, error) {
	var err error
	var memberIds []int64

	err = workflow.ExecuteActivity(ctx, ListCreditMemberIdsByCompanyActivity, company.Company.User.CompanyId).Get(ctx, &memberIds)
	if err != nil {
		return "", err
	}

	for _, memberId := range memberIds {
		workflow.ExecuteActivity(ctx, ResetMemberWalletBalanceActivity, memberId)
	}

	return "Success", nil
}

func ResetWorkflow(ctx workflow.Context) (string, error) {
	retryPolicy := &temporal.RetryPolicy{
		InitialInterval:        time.Second,
		BackoffCoefficient:     2.0,
		MaximumInterval:        600 * time.Second,
		MaximumAttempts:        10,
		NonRetryableErrorTypes: []string{},
	}

	options := workflow.ActivityOptions{
		StartToCloseTimeout: time.Minute,
		RetryPolicy:         retryPolicy,
	}

	ctx = workflow.WithActivityOptions(ctx, options)

	var err error
	var companies []*users.CompanyElementInfo

	err = workflow.ExecuteActivity(ctx, ListCreditCompanyElementInfoActivity).Get(ctx, &companies)
	if err != nil {
		return "", err
	}

	for _, company := range companies {
		workflow.ExecuteChildWorkflow(ctx, ResetWorkflowForCompany, company)
	}

	return "Success", nil
}
