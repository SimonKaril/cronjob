package games

import (
	"context"
	"fmt"

	"git.168tzi.com/cash/common/protocol/games"
	"git.168tzi.com/cash/common/utils"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"github.com/robfig/cron/v3"
	"github.com/zeromicro/go-zero/core/logx"
)

// GamesScheduler 游戏任务调度器
// 职责：只负责定时触发，调用game服务RPC接口
type GamesScheduler struct {
	ctx  *svc.ServiceContext
	cron *cron.Cron
}

// NewGamesScheduler 创建游戏任务调度器
func NewGamesScheduler(ctx *svc.ServiceContext) *GamesScheduler {
	return &GamesScheduler{
		ctx:  ctx,
		cron: cron.New(),
	}
}

// StartTasks 启动所有游戏相关的定时调度
func (s *GamesScheduler) StartTasks() error {
	logx.Info("Starting games scheduler...")

	// 1. 游戏同步任务
	if err := s.addGamesSyncTask(); err != nil {
		return err
	}

	// 2. 游戏投注任务
	if err := s.addGamesBetTask(); err != nil {
		return err
	}

	// 3. 游戏公司任务（按时区）
	if err := s.addGamesCompanyTasks(); err != nil {
		return err
	}

	// 4. 余额变更任务
	if err := s.addBalanceChangeTask(); err != nil {
		return err
	}

	s.cron.Start()
	logx.Info("Games scheduler started successfully")
	return nil
}

// addGamesSyncTask 添加游戏同步任务调度
func (s *GamesScheduler) addGamesSyncTask() error {
	interval := s.ctx.Config.CronjobInterval.GamesSyncInterval
	if interval == "" {
		interval = "0 */12 * * *" // 默认每12小时
	}

	_, err := s.cron.AddFunc(interval, func() {
		defer utils.LogPanic(false)
		s.triggerGamesSync()
	})

	if err != nil {
		return fmt.Errorf("failed to add games sync task: %w", err)
	}

	logx.Infof("Games sync task scheduled with interval: %s", interval)
	return nil
}

// addGamesBetTask 添加游戏投注任务调度
func (s *GamesScheduler) addGamesBetTask() error {
	interval := s.ctx.Config.CronjobInterval.GamesBetInterval
	if interval == "" {
		interval = "0 */4 * * *" // 默认每4小时
	}

	_, err := s.cron.AddFunc(interval, func() {
		defer utils.LogPanic(false)
		s.triggerGamesBet()
	})

	if err != nil {
		return fmt.Errorf("failed to add games bet task: %w", err)
	}

	logx.Infof("Games bet task scheduled with interval: %s", interval)
	return nil
}

// addGamesCompanyTasks 添加游戏公司任务调度
func (s *GamesScheduler) addGamesCompanyTasks() error {
	interval := s.ctx.Config.CronjobInterval.GamesCompanyTaskInterval
	if interval == "" {
		interval = "0 8 * * *" // 默认每天8点
	}

	_, err := s.cron.AddFunc(interval, func() {
		defer utils.LogPanic(false)
		s.triggerGamesCompanyTask()
	})

	if err != nil {
		return fmt.Errorf("failed to add games company task: %w", err)
	}

	logx.Infof("Games company task scheduled with interval: %s", interval)
	return nil
}

// triggerGamesSync 触发游戏同步任务
func (s *GamesScheduler) triggerGamesSync() {
	ctx := context.Background()
	logger := logx.WithContext(ctx)

	logger.Info("Triggering games sync task via RPC...")

	// 调用game服务的RPC接口
	resp, err := s.ctx.RpcCli.GamesRpcClient().TriggerGamesSync(ctx, &games.TriggerGamesSyncRequest{})

	if err != nil {
		logger.Errorf("Failed to trigger games sync via RPC: %v", err)
		return
	}

	if resp.BaseResp == nil || resp.BaseResp.Code != 0 {
		msg := "unknown error"
		if resp.BaseResp != nil {
			msg = resp.BaseResp.Message
		}
		logger.Errorf("Games sync task failed: %s", msg)
		return
	}

	logger.Info("Games sync task triggered successfully")
}

// triggerGamesBet 触发游戏投注任务
func (s *GamesScheduler) triggerGamesBet() {
	ctx := context.Background()
	logger := logx.WithContext(ctx)

	logger.Info("Triggering games bet task via RPC...")

	// 调用game服务的RPC接口
	resp, err := s.ctx.RpcCli.GamesRpcClient().TriggerGamesBet(ctx, &games.TriggerGamesBetRequest{})

	if err != nil {
		logger.Errorf("Failed to trigger games bet via RPC: %v", err)
		return
	}

	if resp.BaseResp == nil || resp.BaseResp.Code != 0 {
		msg := "unknown error"
		if resp.BaseResp != nil {
			msg = resp.BaseResp.Message
		}
		logger.Errorf("Games bet task failed: %s", msg)
		return
	}

	logger.Info("Games bet task triggered successfully")
}

// triggerGamesCompanyTask 触发游戏公司任务
func (s *GamesScheduler) triggerGamesCompanyTask() {
	ctx := context.Background()
	logger := logx.WithContext(ctx)

	logger.Info("Triggering games company task via RPC...")

	// 调用game服务的RPC接口
	resp, err := s.ctx.RpcCli.GamesRpcClient().TriggerGamesCompanyTask(ctx, &games.TriggerGamesCompanyTaskRequest{})

	if err != nil {
		logger.Errorf("Failed to trigger games company task via RPC: %v", err)
		return
	}

	if resp.BaseResp == nil || resp.BaseResp.Code != 0 {
		msg := "unknown error"
		if resp.BaseResp != nil {
			msg = resp.BaseResp.Message
		}
		logger.Errorf("Games company task failed: %s", msg)
		return
	}

	logger.Info("Games company task triggered successfully")
}

// addBalanceChangeTask 添加余额变更任务调度
func (s *GamesScheduler) addBalanceChangeTask() error {
	interval := s.ctx.Config.CronjobInterval.BalanceChangeInterval
	if interval == "" {
		interval = "*/3 * * * * *" // 默认每3秒
	}

	_, err := s.cron.AddFunc(interval, func() {
		defer utils.LogPanic(false)
		s.triggerBalanceChange()
	})

	if err != nil {
		return fmt.Errorf("failed to add balance change task: %w", err)
	}

	logx.Infof("Balance change task scheduled with interval: %s", interval)
	return nil
}

// triggerBalanceChange 触发余额变更任务
func (s *GamesScheduler) triggerBalanceChange() {
	ctx := context.Background()
	logger := logx.WithContext(ctx)

	logger.Info("Triggering balance change task via RPC...")

	// 调用game服务的RPC接口
	resp, err := s.ctx.RpcCli.GamesRpcClient().TriggerBalanceChange(ctx, &games.TriggerBalanceChangeRequest{})

	if err != nil {
		logger.Errorf("Failed to trigger balance change via RPC: %v", err)
		return
	}

	if resp.BaseResp == nil || resp.BaseResp.Code != 0 {
		msg := "unknown error"
		if resp.BaseResp != nil {
			msg = resp.BaseResp.Message
		}
		logger.Errorf("Balance change task failed: %s", msg)
		return
	}

	logger.Info("Balance change task triggered successfully")
}

// Stop 停止调度器
func (s *GamesScheduler) Stop() {
	if s.cron != nil {
		s.cron.Stop()
		logx.Info("Games scheduler stopped")
	}
}
