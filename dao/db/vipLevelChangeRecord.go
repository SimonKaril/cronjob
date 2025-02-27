package db

import (
	"context"
	"errors"

	"git.168tzi.com/cash/common/database/mixin"
	"git.168tzi.com/cash/cronjob/dao/model"
	"gorm.io/gorm"
)

type vipLevelChangeRecordOpr struct {
	mixin.SessionMixin
}

func NewVipMemberOpr(conn gorm.DB) VipLevelChangeRecordDao {
	opr := vipLevelChangeRecordOpr{}
	opr.SetTable(model.TableNameVipLevelChangeRecord)
	opr.SetConnection(conn)
	return &opr
}

func (p *vipLevelChangeRecordOpr) Save(ctx context.Context, vipLevelChangeRecord *model.VipLevelChangeRecord) error {
	var existingVipLevelChangeRecord model.VipLevelChangeRecord
	err := p.GetSessionContext(ctx).Where("company_id = ?", vipLevelChangeRecord.CompanyId).First(&existingVipLevelChangeRecord).Error
	if err == nil {
		existingVipLevelChangeRecord.VipLevelChangeAt = vipLevelChangeRecord.VipLevelChangeAt
		return p.GetSessionContext(ctx).Save(&existingVipLevelChangeRecord).Error
	}
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return p.GetSessionContext(ctx).Create(vipLevelChangeRecord).Error
	}
	return err
}
