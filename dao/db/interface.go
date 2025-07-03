package db

import (
	"context"
	"git.168tzi.com/cash/common/database/mixin"
	"gorm.io/gorm"

	"git.168tzi.com/cash/cronjob/dao/model"
)

type VipLevelChangeRecordDao interface {
	Save(ctx context.Context, vipLevelChangeRecord *model.VipLevelChangeRecord) error
}

type Scopef = func(db *gorm.DB) *gorm.DB

type RebateRecordDao interface {
	mixin.SessionMixinInterface
	Create(ctx context.Context, item *model.RebateRecord) error
	BatchCreate(ctx context.Context, items []*model.RebateRecord) error
	List(ctx context.Context, scope ...Scopef) ([]*model.RebateRecord, error)
	Save(ctx context.Context, config *model.RebateRecord) error
	BatchUpdateTransactionIdField(ctx context.Context, userId int64, currency string, betIds []int64, rebateTransactionId string) error
}
