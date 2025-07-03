package db

import (
	"fmt"
	"git.168tzi.com/cash/common/protocol/cashFlow"
	"gorm.io/gorm"
	"strings"
)

func PaginationScope[T int | int32 | int64](page, pageSize T) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		if page <= 0 {
			page = 1
		}

		//只限制最小的，不限制最大
		if pageSize <= 0 {
			pageSize = 10
		}

		return db.Offset(int((page - 1) * pageSize)).Limit(int(pageSize))
	}
}

func SelfOperationScope(selfOperation bool) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		return db.Where("self_operation = ?", selfOperation)
	}
}

func OrderScope(field string, desc bool) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		s := field
		if desc {
			s = s + " DESC"
		}
		return db.Order(s)
	}
}

func CreateTimeScope(start, end int64) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		if start >= 0 && end > start {
			return db.Where("create_time BETWEEN ? and ?", start, end)
		}
		return db
	}
}

func CreateTimeBeforeScope(before int64) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		if before > 0 {
			return db.Where("create_time <= ?", before)
		}
		return db
	}
}

func CurrencyScope(currency string) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		if currency == "" {
			return db
		}
		return db.Where("currency = ?", currency)
	}
}
func MerchantOrderIdScope(merchantId string) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		if merchantId == "" {
			return db
		}
		return db.Where("`merchant_unique_order_id` like ?", "%"+merchantId+"%")
	}
}

func CompanyScope(companyId int64) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		if companyId == 0 {
			return db
		}
		return db.Where("company_id = ?", companyId)
	}
}

// RebateTransactionIdScope 转为找到rebate_record表记录
func RebateTransactionIdScope(rebateTransactionId string) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		return db.Where("rebate_transaction_id = ?", rebateTransactionId)
	}
}

// RebateTransactionIdNotInScope 转为找到rebate_record表记录
func RebateTransactionIdNotInScope(rebateTransactionId string) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		if rebateTransactionId == "" {
			return db
		}
		return db.Where("rebate_transaction_id != ?", rebateTransactionId)
	}
}

func BankInfoIdScope(bankInfoId int64) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		if bankInfoId == 0 {
			return db
		}
		return db.Where("bank_info_id = ?", bankInfoId)
	}
}

func BankInfoIdsScope(bankInfoIds []int64) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		if len(bankInfoIds) == 0 {
			return db
		}
		return db.Where("bank_info_id in (?)", bankInfoIds)
	}
}

func OnScope(on int64) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		if on == 0 {
			return db
		}
		return db.Where("`on` = ?", on)
	}
}

func IdsScope(ids []int64) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		if len(ids) == 0 {
			return db
		}
		return db.Where("id in (?)", ids)
	}
}

func CurrenciesScope(currencies []string) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		if len(currencies) == 0 {
			return db
		}
		return db.Where("currency in (?)", currencies)
	}
}

func IdNotInScope(ids []int64) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		if len(ids) == 0 {
			return db
		}
		return db.Where("id not in (?)", ids)
	}
}

func AccountTypeIdScope(id int64) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		if id == 0 {
			return db
		}
		return db.Where("account_type_id = ?", id)
	}
}

func AccountTypeTemplateIdScope(id int64) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		if id == 0 {
			return db
		}
		return db.Where("account_type_template_id = ?", id)
	}
}

func UserAccountIdsScope(ids []int64) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		if len(ids) == 0 {
			return db
		}
		return db.Where("user_account_id in (?)", ids)
	}
}

func DepositConfigIdListScope(ids []int64) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		if len(ids) == 0 {
			return db
		}
		return db.Where("deposit_config_id in (?)", ids)
	}
}

func TransactionStatusScope(status int32) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		return db.Where("transaction_status = ?", status)
	}
}

func DepositTypeScope(depositType int32) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		return db.Where("deposit_type = ?", depositType)
	}
}

func UserIdScope(userId int64) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		if userId == 0 {
			return db
		}
		return db.Where("user_id = ?", userId)
	}
}

func UserIdsScope(userIds []int64) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		if len(userIds) == 0 {
			return db
		}
		return db.Where("user_id  in (?)", userIds)
	}
}

func DepositOrderCompanyIdScope(companyId int64) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		if companyId <= 0 {
			return db
		}
		return db.Where(`JSON_UNQUOTE(JSON_EXTRACT(extra, '$."DepositConfigSnapshot"."UserId"')) = ?`, companyId)
	}
}

func NotIdScope(id int64) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		if id == 0 {
			return db
		}
		return db.Where("id != ?", id)
	}
}

func UserAccountFieldsScope(fieldName, value string) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		if fieldName == "" || value == "" {
			return db
		}
		return db.Where(fmt.Sprintf(`JSON_UNQUOTE(JSON_EXTRACT(fields, '$."%s"')) = ?`, fieldName), value)
	}
}

func JsonFieldValueEqualScope(fieldName, path, value string) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		if fieldName == "" || path == "" || value == "" {
			return db
		}
		jsonPath := "$"
		for _, p := range strings.Split(path, ".") {
			jsonPath += fmt.Sprintf(`."%s"`, p)
		}
		return db.Where(`JSON_UNQUOTE(JSON_EXTRACT(`+fieldName+`, ?)) = ?`, jsonPath, value)
	}
}

func JsonFieldValueLikeScope(fieldName, path, value string) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		if fieldName == "" || path == "" || value == "" {
			return db
		}
		jsonPath := "$"
		for _, p := range strings.Split(path, ".") {
			jsonPath += fmt.Sprintf(`."%s"`, p)
		}
		return db.Where(`JSON_UNQUOTE(JSON_EXTRACT(`+fieldName+`, ?)) like ?`, jsonPath, "%"+value+"%")
	}
}

func AdminIdScope(userId int64) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		return db.Where("admin_id = ?", userId)
	}
}

// DepositTypesForCashWalletScope 充值订单如果对应的是现金钱包类型，则depositType应该是以下几种类型
func DepositTypesForCashWalletScope() Scopef {
	return func(db *gorm.DB) *gorm.DB {
		return db.Where("deposit_type in (?)", []int32{
			int32(cashFlow.DepositType_DepositTypeNormal),
			int32(cashFlow.DepositType_DepositTypeWithdrawRefund),
			int32(cashFlow.DepositType_DepositTypeCompanyDeposit),
		})
	}
}

func DepositOrderRequireAmountFlowScope() Scopef {
	return func(db *gorm.DB) *gorm.DB {
		return db.Where("require_amount_flow > 0")
	}
}

func PayModeIdScope(payModeId int64) Scopef {
	return func(db *gorm.DB) *gorm.DB {
		if payModeId == 0 {
			return db
		}
		return db.Where("pay_mode_id = ?", payModeId)
	}
}
