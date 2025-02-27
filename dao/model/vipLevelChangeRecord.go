package model

const TableNameVipLevelChangeRecord = "vip_level_change_record"

type VipLevelChangeRecord struct {
	Id               int64  `gorm:"column:id;primaryKey;autoIncrement;comment:主键"`
	CompanyId        int64  `gorm:"column:company_id;not null;unique;index;comment:公司ID" json:"company_id"` // 公司ID
	Account          string `gorm:"column:account;size:125;not null;comment:账号"`
	VipLevelChangeAt int64  `gorm:"column:vip_level_change_at;not null;default:0;comment:创建时间"`
	CreateTime       int64  `gorm:"column:create_time;autoCreateTime:milli;not null;default:0;comment:创建时间"`
	UpdateTime       int64  `gorm:"column:update_time;autoUpdateTime:milli;not null;default:0;comment:修改时间"`
}
