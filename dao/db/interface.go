package db

import (
	"context"

	"git.168tzi.com/cash/cronjob/dao/model"
)

type VipLevelChangeRecordDao interface {
	Save(ctx context.Context, vipLevelChangeRecord *model.VipLevelChangeRecord) error
}
