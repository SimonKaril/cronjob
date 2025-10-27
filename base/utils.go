package base

import (
	"context"
	"github.com/zeromicro/go-zero/core/logx"
	"time"
)

func IsInt32ListOutOfRange(list []int32, left, right int32) ([]int32, bool) {
	var outOfRange []int32
	for _, num := range list {
		if num < left || num > right {
			outOfRange = append(outOfRange, num)
		}
	}
	return outOfRange, len(outOfRange) > 0
}

func GetStartAndEndOfDayByTimezone(ctx context.Context, t time.Time, timezone string) (int64, int64) {
	return GetStartOfDayByTimezone(ctx, t, timezone), GetEndOfDayByTimezone(ctx, t, timezone)
}

func GetStartOfDayByTimezone(ctx context.Context, t time.Time, timezone string) int64 {
	loc, err := time.LoadLocation(timezone)
	if err != nil {
		logx.WithContext(ctx).Error("load location (%s) failed, err (%+v)", timezone, err)
		loc = time.UTC
	}
	// 转换为指定时区的实时日期与时间，然后再获取当日的开始时间
	curTimeInZone := time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), t.Location()).In(loc)
	return time.Date(curTimeInZone.Year(), curTimeInZone.Month(), curTimeInZone.Day(), 0, 0, 0, 0, loc).UnixMilli()
}

func GetEndOfDayByTimezone(ctx context.Context, t time.Time, timezone string) int64 {
	loc, err := time.LoadLocation(timezone)
	if err != nil {
		logx.WithContext(ctx).Error("load location (%s) failed, err (%+v)", timezone, err)
		loc = time.UTC
	}
	// 转换为指定时区的实时日期与时间，然后再获取当日的开始时间
	curTimeInZone := time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), t.Location()).In(loc)
	return time.Date(curTimeInZone.Year(), curTimeInZone.Month(), curTimeInZone.Day(), 23, 59, 59, 999999999, loc).UnixMilli()
}

// Unique slice去重
func Unique[T comparable](input []T) []T {
	seen := make(map[T]struct{})
	result := make([]T, 0, len(input))
	for _, val := range input {
		if _, ok := seen[val]; !ok {
			seen[val] = struct{}{}
			result = append(result, val)
		}
	}
	return result
}

func ContainsInt32(arr []int32, target int32) bool {
	for _, v := range arr {
		if v == target {
			return true
		}
	}
	return false
}
