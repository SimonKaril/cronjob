package model

import (
	"github.com/shopspring/decimal"
)

const TableNameRebateRecord = "rebate_record"

type RebateRecord struct {
	Id                  int64           `gorm:"primarykey"`                   // 主键
	CompanyId           int64           `gorm:"<-:create"`                    // 公司ID
	UserType            int8            `gorm:"<-:create"`                    // 用户类型 0会员 1代理 2公司 3管理员
	UserId              int64           `gorm:"<-:create"`                    // 用户ID
	GameCategoryId      int64           `gorm:"<-:create"`                    // 游戏大类
	GameTypeId          int64           `gorm:"<-:create"`                    // 游戏类型
	GameId              int64           `gorm:"<-:create"`                    // 游戏ID
	BetId               int64           `gorm:"<-:create"`                    // 注单ID,参考StarRocks数据库表bet_cashback_trans的Bet_id字段
	BetTime             int64           `gorm:"<-:create"`                    // 注单创建时间
	RebateTransactionId string          `gorm:"<-"`                           // 用户每日退水批次序列号(此变量相同的值标识记录参与在同批次退水中)
	Currency            string          `gorm:"<-:create"`                    // 退水币种
	Amount              decimal.Decimal `gorm:"type:decimal(20,6);<-:create"` // 返水金额

	BetWinLoseAmount    decimal.Decimal `gorm:"type:decimal(20,6);<-:create"` // 注单输赢金额
	BetSettlementAmount decimal.Decimal `gorm:"type:decimal(20,6);<-:create"` // 注单结算金额
	BetEffectiveAmount  decimal.Decimal `gorm:"type:decimal(20,6);<-:create"` // 注单有效金额
	BetSettlementTime   int64           `gorm:"<-:create"`                    // 注单结算时间
	CashbackPercent     decimal.Decimal `gorm:"type:decimal(20,6);<-:create"` // 配置返水比例

	RealCashbackPercent     decimal.Decimal `gorm:"type:decimal(20,6);<-:create"` // 实际返水比例
	CashbackAmount          decimal.Decimal `gorm:"type:decimal(20,6);<-:create"` // 配置返水比例
	VirtualCashbackPercent  decimal.Decimal `gorm:"type:decimal(20,6);<-:create"` // 虚水比率
	VirtualCashbackAmount   decimal.Decimal `gorm:"type:decimal(20,6);<-:create"` // 虚水金额
	ProportionalPercent     decimal.Decimal `gorm:"type:decimal(20,6);<-:create"` // 占成比率
	RealProportionalPercent decimal.Decimal `gorm:"type:decimal(20,6);<-:create"` // 实占比率
	ActualCashbackAmount    decimal.Decimal `gorm:"type:decimal(20,6);<-:create"` // 实占退水金额

	CreateTime int64 `gorm:"autoCreateTime:milli;<-:create"` // 创建时间
	UpdateTime int64 `gorm:"autoUpdateTime:milli"`           // 更新时间
}

func (t *RebateRecord) TableName() string {
	return TableNameRebateRecord
}
