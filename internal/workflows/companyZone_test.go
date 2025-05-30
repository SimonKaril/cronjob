package workflows

import (
	"testing"
	"time"
)

func TestCompanyZone(t *testing.T) {
	now := time.Now()
	//companyZone, _ := time.LoadLocation("America/New_York")
	companyZone, _ := time.LoadLocation("Asia/Tokyo")
	companyTime := now.In(companyZone).Format("2006-01-02 15")

	t.Logf("now: %s", now.Format("2006-01-02 15"))
	t.Logf("companyTime: %s", companyTime)
	hour, _, _ := now.In(companyZone).Clock()
	t.Logf("hour: %d", hour)
}
