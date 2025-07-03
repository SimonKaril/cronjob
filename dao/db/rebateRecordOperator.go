package db

import (
	"context"
	"git.168tzi.com/cash/common/database/mixin"
	"git.168tzi.com/cash/cronjob/dao/model"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type RebateRecordOperator struct {
	mixin.SessionMixin
}

func (r *RebateRecordOperator) Create(ctx context.Context, item *model.RebateRecord) error {
	return r.GetSessionContext(ctx).Create(item).Error
}

func (r *RebateRecordOperator) BatchCreate(ctx context.Context, items []*model.RebateRecord) error {
	return r.GetSessionContext(ctx).CreateInBatches(items, len(items)).Clauses(clause.OnConflict{DoNothing: true}).Error
}

func (r *RebateRecordOperator) List(ctx context.Context, scope ...Scopef) ([]*model.RebateRecord, error) {
	var records []*model.RebateRecord
	return records, r.GetSessionContext(ctx).Scopes(scope...).Find(&records).Order("id desc").Error
}

func (r *RebateRecordOperator) Save(ctx context.Context, newRecord *model.RebateRecord) error {
	return r.GetSessionContext(ctx).Save(newRecord).Error
}

func (r *RebateRecordOperator) BatchUpdateTransactionIdField(ctx context.Context, userId int64, currency string, betIds []int64, rebateTransactionId string) error {
	return r.GetSessionContext(ctx).Where("user_id = ? and currency = ? and bet_id in (?)", userId, currency, betIds).UpdateColumn("rebate_transaction_id", rebateTransactionId).Error
}

func NewRebateRecordOperator(db gorm.DB) *RebateRecordOperator {
	opr := RebateRecordOperator{}
	opr.SetTable(model.TableNameRebateRecord)
	opr.SetConnection(db)
	return &opr
}
