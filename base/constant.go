package base

type StartTimeType int8

const (
	Maintain                  StartTimeType = 1
	Downgrade                 StartTimeType = 2
	YearMonthFormat                         = "2006-01"
	YearMonthDayFormat                      = "2006-01-02"
	DefaultAccumulationMonths               = 2 // 默认累计前2个月，主要用于计算累计负佣金
)

type Service string

const (
	GuestService  Service = "guest"
	FormalService Service = "formal"
)

const (
	DefaultBankType               = "N"
	AgentsArrayMinLength          = 2 // 代理数组最小长度
	BankTypeTransferMaxConcurrent = 15
)
