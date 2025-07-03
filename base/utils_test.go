package base

import (
	"context"
	"testing"
	"time"
)

func TestGetStartOfDayByTimezone(t *testing.T) {
	now := time.Now()
	//newYorkLocation, _ := time.LoadLocation("America/New_York")
	StartOfDayByTimezone := GetStartOfDayByTimezone(*new(context.Context), now, "Asia/Tokyo")
	currTime := time.UnixMilli(StartOfDayByTimezone)

	t.Logf("StartOfDayByTimezone is: %v， timestamp=%v", currTime, StartOfDayByTimezone) //输出本地时区时间值东八区23点
}

func TestGetEndOfDayByTimezone(t *testing.T) {
	now := time.Now()
	//TokyoLocation, _ := time.LoadLocation("Asia/Tokyo")
	EndOfDayByTimezone := GetEndOfDayByTimezone(*new(context.Context), now, "Asia/Tokyo")
	currTime := time.UnixMilli(EndOfDayByTimezone)

	t.Logf("StartOfDayByTimezone is: %v", currTime) //输出本地时区时间值
}

func TestUnique(t *testing.T) {
	nums := []int64{1, 1, 3, 3, 2, 2, 4, 4, 4}
	result := Unique(nums)

	t.Logf("result: %v", result)
}
