package main

import (
	"flag"
	"git.168tzi.com/cash/cronjob/internal/config"
	"git.168tzi.com/cash/cronjob/internal/scheduler"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"github.com/zeromicro/go-zero/core/conf"
	"github.com/zeromicro/go-zero/core/logx"
)

var configFile = flag.String("f", "etc/cronjob.yaml", "the config file")

func main() {
	flag.Parse()

	var c config.Config
	if err := conf.Load(*configFile, &c); err != nil {
		logx.Errorf("load config failed: %v", err)
	}
	ctx := svc.NewServiceContext(c)
	logx.DisableStat()
	scheduler.Start(ctx)
}
