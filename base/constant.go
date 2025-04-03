package base

var Timezones = []string{
	"Asia/Shanghai",
	"Asia/Ho_Chi_Minh",
	"America/New_York",
	"America/Chicago",
}

type StartTimeType int8

const (
	Maintain  StartTimeType = 1
	Downgrade StartTimeType = 2
)
