package prizeExplosion

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"git.168tzi.com/cash/common/mq/mqMsg"
	"git.168tzi.com/cash/common/plugin/mq/broker"
	"git.168tzi.com/cash/common/protocol/games"
	"git.168tzi.com/cash/common/protocol/reports"
	"git.168tzi.com/cash/common/svcErr"
	"git.168tzi.com/cash/common/trace"
	"git.168tzi.com/cash/cronjob/internal/svc"
	temporalUtil "git.168tzi.com/cash/cronjob/internal/workflows/temporal"
	"github.com/zeromicro/go-zero/core/logx"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
)

// init 初始化随机数种子
func init() {
	rand.Seed(time.Now().UnixNano())
}

const (
	// Workflow队列名称
	PrizeExplosionGenerationWorkflowQueue = "prize-explosion-generation-workflow-queue"
	PrizeExplosionCleanupWorkflowQueue    = "prize-explosion-cleanup-workflow-queue"
)

type PrizeExplosionLogic struct {
	ctx    context.Context
	svcCtx *svc.ServiceContext
}

// GameInfoResult 游戏信息查询结果
type GameInfoResult struct {
	GameCategoryName string // 游戏分类名称
	GameTypeName     string // 游戏类型名称（产品名称）
	GameIcon         string // 游戏图标（缩略图）
	State            int32  // 全局游戏开关状态：1=启用，2=关闭，0=未查询到（来自GetGobleGameManage的Enabled字段）
	PreviewEnabled   int32  // 敬请期待开关：1=启用，2=关闭，0=未查询到（来自GetGameManageList2Backend）
	RepairEnabled    int32  // 维护开关：1=启用（维护中），2=关闭，0=未查询到（来自GetGobleGameManage）
	RepairStartTime  int64  // 维护开始时间
	RepairEndTime    int64  // 维护结束时间
	HasValidData     bool   // 是否成功查询到游戏数据
}

func NewPrizeExplosionLogic(ctx *svc.ServiceContext) *PrizeExplosionLogic {
	return &PrizeExplosionLogic{
		ctx:    trace.NewContextWithTrace(context.Background()),
		svcCtx: ctx,
	}
}

// ========== Activity定义 ==========

// PrizeExplosionGenerationActivity 爆奖生成Activity
func (l *PrizeExplosionLogic) PrizeExplosionGenerationActivity(ctx context.Context) (err error) {
	logger := logx.WithContext(ctx)

	// 添加 panic recovery 保护
	defer func() {
		if r := recover(); r != nil {
			logger.Errorf("[PrizeExplosionGen] ✗✗✗ PANIC in PrizeExplosionGenerationActivity: %v", r)
			// 打印堆栈信息
			buf := make([]byte, 4096)
			n := runtime.Stack(buf, false)
			logger.Errorf("[PrizeExplosionGen] Stack trace:\n%s", string(buf[:n]))
			err = fmt.Errorf("panic in activity: %v", r)
		}
	}()

	// 检查关键依赖
	if l.svcCtx == nil {
		logger.Error("[PrizeExplosionGen] ✗ svcCtx is nil")
		return fmt.Errorf("svcCtx is nil")
	}

	startTime := time.Now()

	gamesRpcClient := l.svcCtx.RpcCli.GamesRpcClient()
	if gamesRpcClient == nil {
		logger.Error("[PrizeExplosionGen] ✗ GamesRpcClient is nil")
		return fmt.Errorf("GamesRpcClient is nil")
	}

	configListResp, err := gamesRpcClient.GetPrizeExplosionConfigList(ctx, &games.GetPrizeExplosionConfigListRequest{
		Pagination: &games.Pagination{
			Page:     1,
			PageSize: 1000,
		},
		CompanyId: 0, // 0 = 查询所有公司
	})

	if err != nil {
		logger.Errorf("[PrizeExplosionGen] ✗ GetPrizeExplosionConfigList failed: %v", err)
		return err
	}

	if configListResp == nil {
		logger.Errorf("[PrizeExplosionGen] ✗ configListResp is nil")
		return fmt.Errorf("config list response is nil")
	}

	if configListResp.BaseResp == nil {
		logger.Errorf("[PrizeExplosionGen] ✗ configListResp.BaseResp is nil")
		return fmt.Errorf("config list BaseResp is nil")
	}

	if configListResp.BaseResp.Code != svcErr.Success {
		logger.Errorf("[PrizeExplosionGen] ✗ GetPrizeExplosionConfigList code=%d: %s", configListResp.BaseResp.Code, configListResp.BaseResp.Message)
		return fmt.Errorf("get config list failed: %s", configListResp.BaseResp.Message)
	}

	if configListResp.List == nil {
		return nil
	}

	// 筛选出至少有一个端启用的配置（H5/APP 或 PC）
	enabledConfigs := make([]*games.PrizeExplosionConfigData, 0)
	for _, config := range configListResp.List {
		if config == nil {
			continue
		}
		if config.H5AppEnabled == 1 || config.PcEnabled == 1 {
			enabledConfigs = append(enabledConfigs, config)
		}
	}

	logger.Infof("[PrizeExplosionGen] configs total=%d, enabled=%d", len(configListResp.List), len(enabledConfigs))

	if len(enabledConfigs) == 0 {
		return nil
	}

	// 2. 并发处理每个配置，判断是否需要生成
	var generatedCount, skippedCount, failedCount int64 // 使用int64配合atomic操作
	var wg sync.WaitGroup

	// 使用并发处理，但限制并发数量避免资源耗尽
	maxConcurrency := 10 // 最多10个公司同时处理
	semaphore := make(chan struct{}, maxConcurrency)

	for idx, config := range enabledConfigs {
		if config == nil {
			continue
		}

		wg.Add(1)
		go func(idx int, config *games.PrizeExplosionConfigData) {
			defer wg.Done()

			semaphore <- struct{}{}
			defer func() { <-semaphore }()

			shouldGenerate, lastGenTime, lastInterval, err := l.shouldGenerateNow(ctx, config)
			if err != nil {
				logger.Errorf("[PrizeExplosionGen] [Company-%d] ✗ shouldGenerateNow err: %v", config.CompanyId, err)
				atomic.AddInt64(&failedCount, 1)
				return
			}

			if !shouldGenerate {
				atomic.AddInt64(&skippedCount, 1)
				return
			}

			lockKey := fmt.Sprintf("explosion:lock:company_%d", config.CompanyId)
			lockValue := fmt.Sprintf("cronjob_%d", time.Now().UnixNano())

			locked, err := l.acquireLock(ctx, lockKey, lockValue, 30)
			if err != nil {
				logger.Errorf("[PrizeExplosionGen] [Company-%d] ✗ acquireLock err: %v", config.CompanyId, err)
				atomic.AddInt64(&failedCount, 1)
				return
			}

			if !locked {
				atomic.AddInt64(&skippedCount, 1)
				return
			}

			defer l.releaseLock(ctx, lockKey, lockValue)

			// 闸门通过后，立即写入下次允许时间（"先占位、后执行"策略）
			// 确保即使后续生成失败，也不会在下一个调度周期内立即重试
			preInterval := l.randomInt32(config.GenerationIntervalMin, config.GenerationIntervalMax)
			if preErr := l.updateLastGenerationTime(ctx, config.CompanyId, time.Now().Unix(), preInterval); preErr != nil {
				logger.Errorf("[PrizeExplosionGen] [Company-%d] ✗ pre-update last_gen_time err: %v", config.CompanyId, preErr)
			}

			if err := l.generateSingleLog(ctx, config, lastGenTime, lastInterval); err != nil {
				logger.Errorf("[PrizeExplosionGen] [Company-%d] ✗ generateSingleLog err: %v", config.CompanyId, err)
				atomic.AddInt64(&failedCount, 1)
				return
			}

			atomic.AddInt64(&generatedCount, 1)
		}(idx, config)
	}

	wg.Wait()

	duration := time.Since(startTime)
	logger.Infof("[PrizeExplosionGen] done: generated=%d, skipped=%d, failed=%d, duration=%v",
		atomic.LoadInt64(&generatedCount), atomic.LoadInt64(&skippedCount), atomic.LoadInt64(&failedCount), duration)

	return nil
}

// shouldGenerateNow 判断是否应该生成（根据上次生成时间和配置的间隔）
// 返回：(是否应该生成, 上次生成时间戳/秒, 上次使用的间隔/秒, 错误)
func (l *PrizeExplosionLogic) shouldGenerateNow(ctx context.Context, config *games.PrizeExplosionConfigData) (bool, int64, int64, error) {
	logger := logx.WithContext(ctx)
	lastGenTimeKey := fmt.Sprintf("explosion:last_gen_time:%d", config.CompanyId)

	if l.svcCtx == nil || l.svcCtx.Redis == nil {
		logger.Errorf("[PrizeExplosionGen] Redis client is nil, allowing generation by default")
		return true, 0, 0, nil
	}

	lastGenTimeStr, err := l.svcCtx.Redis.Get(lastGenTimeKey)
	if err != nil && err.Error() != "redis: nil" {
		logger.Errorf("[PrizeExplosionGen] [Company-%d] Redis get last_gen_time err: %v", config.CompanyId, err)
		return false, 0, 0, fmt.Errorf("failed to get last generation time from redis: %v", err)
	}

	if lastGenTimeStr == "" {
		return true, 0, 0, nil
	}

	var lastGenTime int64
	if _, err := fmt.Sscanf(lastGenTimeStr, "%d", &lastGenTime); err != nil {
		return true, 0, 0, nil
	}

	lastIntervalKey := fmt.Sprintf("explosion:last_interval:%d", config.CompanyId)
	lastIntervalStr, _ := l.svcCtx.Redis.Get(lastIntervalKey)

	var requiredInterval int64
	if lastIntervalStr != "" {
		if _, err := fmt.Sscanf(lastIntervalStr, "%d", &requiredInterval); err != nil {
			requiredInterval = int64(config.GenerationIntervalMin)
		}
	} else {
		requiredInterval = int64(config.GenerationIntervalMin)
	}

	now := time.Now().Unix()
	timeDiff := now - lastGenTime
	shouldGenerate := timeDiff >= requiredInterval

	if shouldGenerate {
		logger.Infof("[PrizeExplosionGen] [Company-%d] time check passed: timeDiff=%ds >= required=%ds",
			config.CompanyId, timeDiff, requiredInterval)
	}

	return shouldGenerate, lastGenTime, requiredInterval, nil
}

// acquireLock 获取Redis分布式锁
func (l *PrizeExplosionLogic) acquireLock(ctx context.Context, key, value string, expireSeconds int) (bool, error) {
	// 检查 Redis 客户端
	if l.svcCtx == nil || l.svcCtx.Redis == nil {
		return false, fmt.Errorf("redis client is nil")
	}

	// 使用SetnxEx实现分布式锁
	// SetnxEx: 只在键不存在时设置值并设置过期时间，返回true表示获取锁成功
	locked, err := l.svcCtx.Redis.SetnxEx(key, value, expireSeconds)
	if err != nil {
		return false, fmt.Errorf("failed to acquire lock: %v", err)
	}

	return locked, nil
}

// releaseLock 释放Redis分布式锁（使用Lua脚本保证安全）
func (l *PrizeExplosionLogic) releaseLock(ctx context.Context, key, value string) error {
	// 检查 Redis 客户端
	if l.svcCtx == nil || l.svcCtx.Redis == nil {
		return fmt.Errorf("redis client is nil")
	}

	// 使用Lua脚本原子性地检查和删除锁
	// 只有当锁的值匹配时才删除，防止误删其他实例的锁
	luaScript := `
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("del", KEYS[1])
else
    return 0
end
`

	_, err := l.svcCtx.Redis.Eval(luaScript, []string{key}, []string{value})
	if err != nil {
		return fmt.Errorf("failed to release lock: %v", err)
	}

	return nil
}

// updateLastGenerationTime 更新上次生成时间和间隔到Redis（公司维度）
// genTimeUnix: 本次生成时间（Unix秒时间戳）
// intervalSeconds: 下次生成间隔（秒）
func (l *PrizeExplosionLogic) updateLastGenerationTime(ctx context.Context, companyID int64, genTimeUnix int64, intervalSeconds int32) error {
	logger := logx.WithContext(ctx)

	if l.svcCtx == nil || l.svcCtx.Redis == nil {
		return fmt.Errorf("redis client is nil")
	}

	// TTL 设为 interval 的 3 倍，确保 Redis 异常后不会永久卡住
	timeKey := fmt.Sprintf("explosion:last_gen_time:%d", companyID)
	timeValue := fmt.Sprintf("%d", genTimeUnix)
	timeTTL := int(intervalSeconds) * 3
	if timeTTL < 300 {
		timeTTL = 300
	}

	intervalKey := fmt.Sprintf("explosion:last_interval:%d", companyID)
	intervalValue := fmt.Sprintf("%d", intervalSeconds)

	if err := l.svcCtx.Redis.Setex(timeKey, timeValue, timeTTL); err != nil {
		logger.Errorf("[PrizeExplosionGen] [Company-%d] Redis set last_gen_time err: %v", companyID, err)
		return fmt.Errorf("failed to update last generation time: %v", err)
	}

	if err := l.svcCtx.Redis.Setex(intervalKey, intervalValue, timeTTL); err != nil {
		logger.Errorf("[PrizeExplosionGen] [Company-%d] Redis set last_interval err: %v", companyID, err)
		return fmt.Errorf("failed to update last interval: %v", err)
	}

	return nil
}

// generateSingleLog 为单个配置生成一条爆奖日志
// lastGenTime: 上次生成时间（Unix秒），0表示第一次生成
// lastInterval: 上次使用的间隔（秒），0表示第一次生成
func (l *PrizeExplosionLogic) generateSingleLog(ctx context.Context, config *games.PrizeExplosionConfigData, lastGenTime int64, lastInterval int64) (err error) {
	logger := logx.WithContext(ctx)

	// 添加 panic recovery 保护
	defer func() {
		if r := recover(); r != nil {
			logger.Errorf("[PrizeExplosionGen] ✗✗✗ PANIC in generateSingleLog for company %d: %v", config.CompanyId, r)
			err = fmt.Errorf("panic in generateSingleLog: %v", r)
		}
	}()

	generateStart := time.Now()

	if config == nil {
		return fmt.Errorf("config is nil")
	}

	if len(config.CurrencyTypes) == 0 {
		logger.Errorf("[PrizeExplosionGen] [Company-%d] no currency types configured", config.CompanyId)
		return fmt.Errorf("no currency types configured for company %d", config.CompanyId)
	}

	lastCurrencyKey := fmt.Sprintf("explosion:last_currency:%d", config.CompanyId)
	var lastCurrency string
	if l.svcCtx != nil && l.svcCtx.Redis != nil {
		lastCurrency, _ = l.svcCtx.Redis.Get(lastCurrencyKey)
	}

	var randomCurrency string
	if len(config.CurrencyTypes) > 1 && lastCurrency != "" {
		maxAttempts := 5
		for i := 0; i < maxAttempts; i++ {
			randomCurrency = config.CurrencyTypes[rand.Intn(len(config.CurrencyTypes))]
			if randomCurrency != lastCurrency {
				break
			}
		}
	} else {
		randomCurrency = config.CurrencyTypes[rand.Intn(len(config.CurrencyTypes))]
	}

	if len(config.GameTypes) == 0 {
		logger.Errorf("[PrizeExplosionGen] [Company-%d] no game types configured", config.CompanyId)
		return fmt.Errorf("no game types configured for company %d", config.CompanyId)
	}

	// 按 categoryKey 分组批量查询游戏状态
	categoryKeys := make(map[string]bool)
	for _, gt := range config.GameTypes {
		if gt != nil {
			categoryKeys[gt.CategoryKey] = true
		}
	}

	// gameStatusMap: key="categoryKey/gameTypeKey" → value=GameInfoResult
	gameStatusMap := make(map[string]*GameInfoResult)

	for catKey := range categoryKeys {
		// 一次查全局配置（该category下所有游戏的维护和全局开关）
		gobleCtx, gobleCancel := context.WithTimeout(ctx, 3*time.Second)
		gobleResp, gobleErr := l.svcCtx.RpcCli.GamesRpcClient().GetGobleGameManage(gobleCtx, &games.GetGobleGameManageRequest{
			CategoryKey: catKey,
			Pagination:  &games.Pagination{Page: 1, PageSize: 1000},
		})
		gobleCancel()

		gobleMap := make(map[string]*games.GameGobleManage)
		if gobleErr == nil && gobleResp != nil && gobleResp.BaseResp != nil && gobleResp.BaseResp.Code == svcErr.Success {
			for _, g := range gobleResp.List {
				if g != nil {
					gobleMap[g.GameTypeKey] = g
				}
			}
		} else {
			logger.Errorf("[PrizeExplosionGen] [Company-%d] GetGobleGameManage category=%s err: %v", config.CompanyId, catKey, gobleErr)
		}

		gameCtx, gameCancel := context.WithTimeout(ctx, 3*time.Second)
		companyResp, companyErr := l.svcCtx.RpcCli.GamesRpcClient().GetGameManageList2Backend(gameCtx, &games.GetGameManageListRequest{
			CategoryKey: catKey,
			CompanyId:   config.CompanyId,
			State:       -1,
			Pagination:  &games.Pagination{Page: 1, PageSize: 1000},
		})
		gameCancel()

		companyMap := make(map[string]*games.GameManage)
		if companyErr == nil && companyResp != nil && companyResp.BaseResp != nil && companyResp.BaseResp.Code == svcErr.Success {
			for _, gm := range companyResp.List {
				if gm != nil {
					companyMap[gm.GameTypeKey] = gm
				}
			}
		} else {
			logger.Errorf("[PrizeExplosionGen] [Company-%d] GetGameManageList2Backend category=%s err: %v", config.CompanyId, catKey, companyErr)
		}

		for _, gt := range config.GameTypes {
			if gt == nil || gt.CategoryKey != catKey {
				continue
			}
			mapKey := fmt.Sprintf("%s/%s", gt.CategoryKey, gt.GameTypeKey)
			info := &GameInfoResult{HasValidData: false}

			var globalEnabled int32
			if goble, ok := gobleMap[gt.GameTypeKey]; ok {
				globalEnabled = goble.Enabled
				info.RepairEnabled = goble.RepairEnabled
				info.RepairStartTime = goble.RepairStartTime
				info.RepairEndTime = goble.RepairEndTime
				info.HasValidData = true
			}

			var companyEnabled int32
			if gm, ok := companyMap[gt.GameTypeKey]; ok {
				companyEnabled = gm.Enabled
				info.GameCategoryName = gm.GameCategoryName
				info.GameTypeName = gm.GameTypeName
				if gm.PreviewEnabled != 0 {
					info.PreviewEnabled = gm.PreviewEnabled
				} else {
					info.PreviewEnabled = 2
				}
				info.HasValidData = true

				if gm.MultiThumb != nil {
					if zh, ok := gm.MultiThumb["zh-CN"]; ok && zh != "" {
						info.GameIcon = zh
					} else {
						for _, thumb := range gm.MultiThumb {
							if thumb != "" {
								info.GameIcon = thumb
								break
							}
						}
					}
				}
				if info.GameIcon == "" && gm.Thumb != "" {
					info.GameIcon = gm.Thumb
				}
			}

			if globalEnabled == 1 && companyEnabled == 1 {
				info.State = 1
			} else if globalEnabled != 0 || companyEnabled != 0 {
				info.State = 2
			}

			if info.HasValidData {
				if info.State == 0 {
					info.State = 2
				}
				if info.PreviewEnabled == 0 {
					info.PreviewEnabled = 2
				}
				if info.RepairEnabled == 0 {
					info.RepairEnabled = 2
				}
			}

			gameStatusMap[mapKey] = info
		}
	}

	// 筛选可用游戏
	var availableGames []*games.GameTypeConfigMessage
	var availableGameInfos []*GameInfoResult

	for _, gt := range config.GameTypes {
		if gt == nil {
			continue
		}
		mapKey := fmt.Sprintf("%s/%s", gt.CategoryKey, gt.GameTypeKey)
		info, exists := gameStatusMap[mapKey]

		if !exists || info == nil || !info.HasValidData {
			continue
		}
		if info.State != 1 || info.PreviewEnabled == 1 || info.RepairEnabled == 1 {
			continue
		}

		availableGames = append(availableGames, gt)
		availableGameInfos = append(availableGameInfos, info)
	}

	if len(availableGames) == 0 {
		logger.Errorf("[PrizeExplosionGen] [Company-%d] no available game (total=%d), all closed/preview/maintenance", config.CompanyId, len(config.GameTypes))
		createdAtSec := time.Now().Unix()
		nextGenerationInterval := l.randomInt32(config.GenerationIntervalMin, config.GenerationIntervalMax)
		if err := l.updateLastGenerationTime(ctx, config.CompanyId, createdAtSec, nextGenerationInterval); err != nil {
			logger.Errorf("[PrizeExplosionGen] ⚠ Failed to update last generation time: %v", err)
		}
		return fmt.Errorf("no available game, all %d games unavailable", len(config.GameTypes))
	}

	// 2.3 从可用游戏中随机选一个（尽量避免和上次重复）
	var selectedGame *games.GameTypeConfigMessage
	var gameInfo *GameInfoResult

	lastGameKey := fmt.Sprintf("explosion:last_game:%d", config.CompanyId)
	var lastGameValue string
	if l.svcCtx != nil && l.svcCtx.Redis != nil {
		lastGameValue, _ = l.svcCtx.Redis.Get(lastGameKey)
	}

	if len(availableGames) == 1 {
		selectedGame = availableGames[0]
		gameInfo = availableGameInfos[0]
	} else {
		selectedIdx := rand.Intn(len(availableGames))
		for i := 0; i < 5; i++ {
			candidate := availableGames[selectedIdx]
			candidateKey := fmt.Sprintf("%s|%s", candidate.CategoryKey, candidate.GameTypeKey)
			if candidateKey != lastGameValue {
				break
			}
			selectedIdx = rand.Intn(len(availableGames))
		}
		selectedGame = availableGames[selectedIdx]
		gameInfo = availableGameInfos[selectedIdx]
	}

	gameCategory := ""
	productName := ""
	gameIcon := ""

	if gameInfo != nil {
		gameCategory = gameInfo.GameCategoryName
		productName = gameInfo.GameTypeName
		gameIcon = gameInfo.GameIcon
	}

	if gameCategory == "" {
		gameCategory = l.getGameCategoryName(selectedGame.CategoryKey)
	}
	if productName == "" {
		productName = fmt.Sprintf("游戏-%s", selectedGame.GameTypeKey)
	}

	// 查询真实最大输赢
	realMaxWin := 0.0
	maskedAccount := ""
	realMaxWinResp, err := l.queryRealMaxWin(ctx, config.CompanyId, selectedGame, randomCurrency)
	if err != nil {
		logger.Errorf("[PrizeExplosionGen] [Company-%d] queryRealMaxWin err: %v, use config range", config.CompanyId, err)
	} else if realMaxWinResp != nil {
		logger.Infof("[PrizeExplosionGen] [Company-%d] queryRealMaxWin resp: maxWin=%.2f, records=%d",
			config.CompanyId, realMaxWinResp.MaxWinAmount, realMaxWinResp.RecordCount)
		if realMaxWinResp.MaxWinAmount > 0 {
			realMaxWin = realMaxWinResp.MaxWinAmount
		}
	}

	maskedAccount = generateFakeMaskedAccount()

	prizeAmount := l.calculatePrizeAmount(realMaxWin, config.PrizeAmountMin, config.PrizeAmountMax)

	createdAtMs := time.Now().UnixMilli()
	createdAtSec := createdAtMs / 1000

	var actualInterval int32
	if lastGenTime == 0 {
		actualInterval = l.randomInt32(config.GenerationIntervalMin, config.GenerationIntervalMax)
	} else {
		realInterval := int32(createdAtSec - lastGenTime)
		if realInterval > config.GenerationIntervalMax {
			actualInterval = l.randomInt32(config.GenerationIntervalMin, config.GenerationIntervalMax)
		} else if realInterval <= 0 {
			actualInterval = config.GenerationIntervalMin
			logger.Errorf("[PrizeExplosionGen] [Company-%d] invalid interval %ds, use min=%ds", config.CompanyId, realInterval, actualInterval)
		} else {
			actualInterval = realInterval
		}
	}

	nextGenerationInterval := l.randomInt32(config.GenerationIntervalMin, config.GenerationIntervalMax)

	// 生成备注信息
	now := time.Now()
	hourStart := time.Date(now.Year(), now.Month(), now.Day(), now.Hour(), 0, 0, 0, now.Location())
	timeRange := fmt.Sprintf("%s ~ %s", hourStart.Format("15:04"), now.Format("15:04"))

	var remark string
	if realMaxWin > 0 {
		remark = fmt.Sprintf("时段: %s, 真实最大输赢: %.2f, 配置区间: [%.0f, %.0f]",
			timeRange, realMaxWin, config.PrizeAmountMin, config.PrizeAmountMax)
	} else {
		remark = fmt.Sprintf("时段: %s, 无真实数据, 配置区间: [%.0f, %.0f]",
			timeRange, config.PrizeAmountMin, config.PrizeAmountMax)
	}

	saveCtx, saveCancel := context.WithTimeout(ctx, 5*time.Second)
	defer saveCancel()

	logger.Infof("[PrizeExplosionGen] SavePrizeExplosionLog req: company=%d, game=%s/%s, currency=%s, amount=%.2f, account=%s, interval=%ds",
		config.CompanyId, selectedGame.CategoryKey, selectedGame.GameTypeKey, randomCurrency, prizeAmount, maskedAccount, actualInterval)

	saveResp, err := l.svcCtx.RpcCli.GamesRpcClient().SavePrizeExplosionLog(saveCtx, &games.SavePrizeExplosionLogRequest{
		ConfigId:           config.Id,
		CompanyId:          config.CompanyId,
		Currency:           randomCurrency,
		GameCategory:       gameCategory,
		CategoryKey:        selectedGame.CategoryKey,
		GameTypeKey:        selectedGame.GameTypeKey,
		ProductName:        productName,
		GameIcon:           gameIcon,
		PrizeAmount:        prizeAmount,
		GenerationInterval: actualInterval,
		MaskedAccount:      maskedAccount,
		Remark:             remark,
		CreatedAt:          createdAtMs,
	})

	if err != nil {
		logger.Errorf("[PrizeExplosionGen] [Company-%d] SavePrizeExplosionLog err: %v", config.CompanyId, err)
		return err
	}

	if saveResp == nil {
		logger.Errorf("[PrizeExplosionGen] [Company-%d] SavePrizeExplosionLog resp is nil", config.CompanyId)
		return fmt.Errorf("save response is nil")
	}

	if saveResp.BaseResp == nil {
		logger.Errorf("[PrizeExplosionGen] [Company-%d] SavePrizeExplosionLog BaseResp is nil", config.CompanyId)
		return fmt.Errorf("save response BaseResp is nil")
	}

	if saveResp.BaseResp.Code != svcErr.Success {
		logger.Errorf("[PrizeExplosionGen] [Company-%d] SavePrizeExplosionLog code=%d: %s", config.CompanyId, saveResp.BaseResp.Code, saveResp.BaseResp.Message)
		return fmt.Errorf("save log failed: %s", saveResp.BaseResp.Message)
	}

	if saveResp.LogData == nil {
		logger.Errorf("[PrizeExplosionGen] [Company-%d] SavePrizeExplosionLog LogData is nil", config.CompanyId)
		return fmt.Errorf("invalid save response: LogData is nil")
	}

	logID := saveResp.LogId
	logger.Infof("[PrizeExplosionGen] SavePrizeExplosionLog resp: company=%d, logId=%d", config.CompanyId, logID)

	// games 服务可能不会在响应中回写 MaskedAccount，用本地生成值补全
	if saveResp.LogData.MaskedAccount == "" && maskedAccount != "" {
		saveResp.LogData.MaskedAccount = maskedAccount
		logger.Infof("[PrizeExplosionGen] [Company-%d] patched LogData.MaskedAccount=%s", config.CompanyId, maskedAccount)
	}

	if err := l.updateRedisCache(ctx, config.CompanyId, int(config.DisplayLimit), saveResp.LogData); err != nil {
		logger.Errorf("[PrizeExplosionGen] [Company-%d] updateRedisCache err: %v", config.CompanyId, err)
	}

	if err := l.sendKafkaMessage(ctx, config.CompanyId, logID, saveResp.LogData); err != nil {
		logger.Errorf("[PrizeExplosionGen] [Company-%d] sendKafkaMessage err: %v", config.CompanyId, err)
	}

	if l.svcCtx != nil && l.svcCtx.Redis != nil {
		lastGameKey := fmt.Sprintf("explosion:last_game:%d", config.CompanyId)
		lastGameValue := fmt.Sprintf("%s|%s", selectedGame.CategoryKey, selectedGame.GameTypeKey)
		if err := l.svcCtx.Redis.Setex(lastGameKey, lastGameValue, 3600); err != nil {
			logger.Errorf("[PrizeExplosionGen] [Company-%d] Redis set last_game err: %v", config.CompanyId, err)
		}

		lastCurrencyKey := fmt.Sprintf("explosion:last_currency:%d", config.CompanyId)
		if err := l.svcCtx.Redis.Setex(lastCurrencyKey, randomCurrency, 3600); err != nil {
			logger.Errorf("[PrizeExplosionGen] [Company-%d] Redis set last_currency err: %v", config.CompanyId, err)
		}
	}

	if err := l.updateLastGenerationTime(ctx, config.CompanyId, createdAtSec, nextGenerationInterval); err != nil {
		logger.Errorf("[PrizeExplosionGen] [Company-%d] updateLastGenerationTime err: %v", config.CompanyId, err)
	}

	nextGenTimeStr := time.Unix(createdAtSec+int64(nextGenerationInterval), 0).Format("2006-01-02 15:04:05")
	logger.Infof("[PrizeExplosionGen] ✓ company=%d logId=%d amount=%.2f %s game=%s/%s nextAllowAt=%s cost=%v",
		config.CompanyId, logID, prizeAmount, randomCurrency,
		selectedGame.CategoryKey, selectedGame.GameTypeKey, nextGenTimeStr, time.Since(generateStart))

	return nil
}

// selectRandomGame 随机选择游戏（避免与上次重复）
func (l *PrizeExplosionLogic) selectRandomGame(ctx context.Context, config *games.PrizeExplosionConfigData) (*games.GameTypeConfigMessage, error) {
	gameTypes := config.GameTypes
	if len(gameTypes) == 0 {
		return nil, fmt.Errorf("no game types available")
	}

	// 从 Redis 获取上次选择的游戏（避免数据库查询延迟）
	lastGameKey := fmt.Sprintf("explosion:last_game:%d", config.CompanyId)
	var lastGameTypeKey string

	if l.svcCtx != nil && l.svcCtx.Redis != nil {
		lastGameTypeKey, _ = l.svcCtx.Redis.Get(lastGameKey)
	}

	if len(gameTypes) == 1 {
		if gameTypes[0] == nil {
			return nil, fmt.Errorf("game type is nil")
		}
		return gameTypes[0], nil
	}

	// 随机选择（最多尝试10次避免重复）
	maxAttempts := 10
	var selectedGame *games.GameTypeConfigMessage

	for i := 0; i < maxAttempts; i++ {
		randomIndex := rand.Intn(len(gameTypes))
		selectedGame = gameTypes[randomIndex]

		// 检查nil
		if selectedGame == nil {
			continue
		}

		// 构建完整的游戏标识（category + gameType）
		currentGameKey := fmt.Sprintf("%s|%s", selectedGame.CategoryKey, selectedGame.GameTypeKey)
		lastGameKey := lastGameTypeKey // Redis 中存储的是 "category|gameType" 格式

		if currentGameKey != lastGameKey {
			return selectedGame, nil
		}
	}

	if selectedGame == nil {
		return nil, fmt.Errorf("no valid game found after %d attempts", maxAttempts)
	}

	return selectedGame, nil
}

// queryGameInfo 查询游戏信息（调用Games RPC，与Gateway保持一致）
func (l *PrizeExplosionLogic) queryGameInfo(ctx context.Context, companyID int64, selectedGame *games.GameTypeConfigMessage) (*GameInfoResult, error) {
	logger := logx.WithContext(ctx)

	result := &GameInfoResult{
		State:          0,
		PreviewEnabled: 0,
		RepairEnabled:  0,
		HasValidData:   false,
	}

	gobleReq := &games.GetGobleGameManageRequest{
		CategoryKey: selectedGame.CategoryKey,
		Pagination: &games.Pagination{
			Page:     1,
			PageSize: 1000,
		},
	}
	// 加超时限制，避免 RPC 慢导致整个生成流程卡住
	gobleCtx, gobleCancel := context.WithTimeout(ctx, 3*time.Second)
	defer gobleCancel()

	gobleRpcStart := time.Now()
	gobleResp, err := l.svcCtx.RpcCli.GamesRpcClient().GetGobleGameManage(gobleCtx, gobleReq)
	gobleRpcDuration := time.Since(gobleRpcStart)

	if err == nil && gobleResp != nil && gobleResp.BaseResp != nil && gobleResp.BaseResp.Code == svcErr.Success {
		for _, goble := range gobleResp.List {
			if goble != nil && goble.GameCategoryKey == selectedGame.CategoryKey && goble.GameTypeKey == selectedGame.GameTypeKey {
				result.RepairEnabled = goble.RepairEnabled
				result.RepairStartTime = goble.RepairStartTime
				result.RepairEndTime = goble.RepairEndTime
				result.State = goble.Enabled
				result.HasValidData = true
				break
			}
		}
	} else {
		logger.Errorf("[PrizeExplosionGen] queryGameInfo: GetGobleGameManage err=%v, cost=%v", err, gobleRpcDuration)
	}

	// 2. 调用 GetGameManageList2Backend 获取游戏状态和PreviewEnabled（与Gateway保持一致）
	rpcReq := &games.GetGameManageListRequest{
		CategoryKey: selectedGame.CategoryKey,
		TypeKey:     selectedGame.GameTypeKey,
		CompanyId:   companyID,
		State:       -1, // -1表示查询所有状态
		Pagination: &games.Pagination{
			Page:     1,
			PageSize: 1,
		},
	}

	// 加超时限制
	gameCtx, gameCancel := context.WithTimeout(ctx, 3*time.Second)
	defer gameCancel()

	gameRpcStart := time.Now()
	resp, err := l.svcCtx.RpcCli.GamesRpcClient().GetGameManageList2Backend(gameCtx, rpcReq)
	gameRpcDuration := time.Since(gameRpcStart)

	if err != nil {
		logger.Errorf("[PrizeExplosionGen] queryGameInfo: GetGameManageList2Backend err=%v, cost=%v", err, gameRpcDuration)
		return result, nil
	}

	if resp == nil {
		logger.Errorf("[PrizeExplosionGen] queryGameInfo: GetGameManageList2Backend resp is nil")
		return result, nil
	}

	if resp.BaseResp != nil && resp.BaseResp.Code != svcErr.Success {
		logger.Errorf("[PrizeExplosionGen] queryGameInfo: GetGameManageList2Backend code=%d: %s", resp.BaseResp.Code, resp.BaseResp.Message)
		return result, nil
	}

	if len(resp.List) > 0 {
		gameManage := resp.List[0]
		if gameManage == nil {
			return result, nil
		}

		result.GameCategoryName = gameManage.GameCategoryName
		result.GameTypeName = gameManage.GameTypeName

		companyEnabled := gameManage.Enabled
		if companyEnabled != 0 {
			result.State = companyEnabled
		} else if result.State == 0 {
			result.State = companyEnabled
		}

		if gameManage.PreviewEnabled != 0 {
			result.PreviewEnabled = gameManage.PreviewEnabled
		} else {
			result.PreviewEnabled = 2
		}

		result.HasValidData = true

		if gameManage.MultiThumb != nil {
			if zhThumb, ok := gameManage.MultiThumb["zh"]; ok && zhThumb != "" {
				result.GameIcon = zhThumb
			} else {
				for _, thumb := range gameManage.MultiThumb {
					if thumb != "" {
						result.GameIcon = thumb
						break
					}
				}
			}
		}

		if result.GameIcon == "" && gameManage.Thumb != "" {
			result.GameIcon = gameManage.Thumb
		}
	}

	if result.HasValidData {
		if result.State == 0 {
			result.State = 2
		}
		if result.RepairEnabled == 0 {
			result.RepairEnabled = 2
		}
	}

	return result, nil
}

// queryRealMaxWin 查询真实最大输赢数据（调用Reports RPC）
// 按照规则A：取当前整点至当前时间内的会员注单数据
// 例如：当前时间为 19:30 → 取 19:00 – 19:30
func (l *PrizeExplosionLogic) queryRealMaxWin(ctx context.Context, companyID int64, selectedGame *games.GameTypeConfigMessage, currency string) (*reports.GetMaxWinByCompanyResponse, error) {
	logger := logx.WithContext(ctx)

	// 计算时间范围：当前整点到当前时间
	now := time.Now()
	// 整点时间：年月日时，分秒清零
	hourStart := time.Date(now.Year(), now.Month(), now.Day(), now.Hour(), 0, 0, 0, now.Location())

	startTimeStamp := hourStart.Unix() // 开始时间戳（秒）
	endTimeStamp := now.Unix()         // 结束时间戳（秒）

	logger.Infof("[PrizeExplosionGen] queryRealMaxWin req: company=%d, game=%s/%s, currency=%s, range=%s~%s",
		companyID, selectedGame.CategoryKey, selectedGame.GameTypeKey, currency,
		hourStart.Format("15:04:05"), now.Format("15:04:05"))

	// 调用Reports RPC，使用自定义时间范围
	// 传 CategoryKey 和 GameTypeKey，按 公司+游戏+币种 维度查询最大中奖
	// 确保每个游戏的真实数据独立，不会被其他游戏的数据影响
	// 加超时限制，避免 StarRocks 慢查询拖住整个生成流程
	rpcCtx, rpcCancel := context.WithTimeout(ctx, 5*time.Second)
	defer rpcCancel()
	resp, err := l.svcCtx.RpcCli.ReportRpcClient().GetMaxWinByCompany(rpcCtx, &reports.GetMaxWinByCompanyRequest{
		CompanyId:      companyID,
		Currency:       currency,
		CategoryKey:    selectedGame.CategoryKey, // 游戏分类
		GameTypeKey:    selectedGame.GameTypeKey, // 游戏类型
		StartTimeStamp: startTimeStamp,           // 整点开始时间
		EndTimeStamp:   endTimeStamp,             // 当前时间
	})

	if err != nil {
		logger.Errorf("[PrizeExplosionGen] queryRealMaxWin: GetMaxWinByCompany err: %v", err)
		return nil, fmt.Errorf("RPC call failed: %v", err)
	}

	if resp == nil {
		return nil, fmt.Errorf("response is nil")
	}

	if resp.BaseResp != nil && resp.BaseResp.Code != svcErr.Success {
		logger.Errorf("[PrizeExplosionGen] queryRealMaxWin: GetMaxWinByCompany code=%d: %s", resp.BaseResp.Code, resp.BaseResp.Message)
		return nil, fmt.Errorf("RPC returned error code %d: %s", resp.BaseResp.Code, resp.BaseResp.Message)
	}

	return resp, nil
}

// getGameCategoryName 根据 categoryKey 获取游戏分类名称
func (l *PrizeExplosionLogic) getGameCategoryName(categoryKey string) string {
	// TODO: 从配置或RPC查询游戏分类名称
	// 临时映射（转换为小写进行匹配）
	categoryMap := map[string]string{
		"lottery": "彩票",
		"slot":    "电子游戏",
		"live":    "真人",
		"sport":   "体育",
		"fish":    "捕鱼",
		"chess":   "棋牌",
	}

	// 转换为小写再查找
	lowerKey := strings.ToLower(categoryKey)
	if name, ok := categoryMap[lowerKey]; ok {
		return name
	}

	return categoryKey
}

// calculatePrizeAmount 计算派奖金额
// 按照规则B：派奖金额随机生成逻辑
// a. 真实数据大于设置的派奖最大金额：直接取真实数据为展示
// b. 真实数据小于设置的派奖最大金额：根据真实数据取值规则取配置的派奖金额区间为随机生成数
//   - 例如：配置 1-20，真实数据 10，则生成 11-20 的随机数（真实数据+1）
//   - 例如：配置 5000-100000，真实数据 50000，则生成 50001-100000（真实数据+1）
//   - 如果真实数据+1后小于配置最小值，则使用配置最小值作为起点
//
// c. 当天无数据 - 直接根据配置的区间数值随机生成派奖金额
func (l *PrizeExplosionLogic) calculatePrizeAmount(realMaxWin, minAmount, maxAmount float64) float64 {
	if realMaxWin > maxAmount {
		// 规则a：真实数据超过配置最大值，直接使用真实数据为展示
		return roundFloat(realMaxWin, 2)
	} else if realMaxWin > 0 {
		// 规则b：有真实数据，生成 [真实数据+1, 最大值] 之间的值
		// 真实数据 + 1.0 确保生成的金额严格大于真实数据
		rangeMin := realMaxWin + 1.0

		// 如果真实数据+1后还是小于配置最小值，使用配置最小值
		if rangeMin < minAmount {
			rangeMin = minAmount
		}

		rangeMax := maxAmount

		// 如果真实数据+1已经大于等于最大值，直接返回最大值
		if rangeMin >= rangeMax {
			return roundFloat(maxAmount, 2)
		}

		// 随机生成 [真实数据+1, 最大值] 之间的值
		return roundFloat(rangeMin+rand.Float64()*(rangeMax-rangeMin), 2)
	} else {
		// 规则c：无真实数据（0或负数），在配置区间内随机
		return roundFloat(minAmount+rand.Float64()*(maxAmount-minAmount), 2)
	}
}

// randomInt32 生成指定范围内的随机int32
func (l *PrizeExplosionLogic) randomInt32(min, max int32) int32 {
	if min >= max {
		return min
	}
	return min + rand.Int31n(max-min+1)
}

// roundFloat 保留指定位数小数
func roundFloat(val float64, precision int) float64 {
	ratio := float64(1)
	for i := 0; i < precision; i++ {
		ratio *= 10
	}
	return float64(int(val*ratio+0.5)) / ratio
}

// maskAccount 账号脱敏处理（按照规则：首字符 + 5个星号 + 1个尾部字符）
func maskAccount(account string) string {
	if account == "" {
		return ""
	}

	// 将字符串转为rune数组以正确处理中文等多字节字符
	runes := []rune(account)
	length := len(runes)

	// 如果账号长度太短，无法按照规则脱敏，返回原账号
	if length <= 1 {
		return account // 太短，不脱敏
	}

	// 按照规则：首字符 + 5个星号 + 1个尾部字符
	// 首字符：取账号的第一个字符
	firstChar := string(runes[0])

	// 尾部字符：取账号的最后一个字符
	lastChar := string(runes[length-1])

	// 组合：首字符 + 5个星号 + 尾部字符
	return firstChar + "*****" + lastChar
}

// generateFakeMaskedAccount 生成假的脱敏账号
// 规则：首字符(a-z小写字母) + 5个星号 + 尾部(1个数字或小写字母)
// 示例：a*****9, b*****x, c*****5, d*****2
func generateFakeMaskedAccount() string {
	// 首字符：a-z 随机小写字母
	firstChar := string('a' + rune(rand.Intn(26)))

	// 尾部：数字(0-9)或小写字母(a-z)随机选择
	// 36个字符：0-9(10个) + a-z(26个)
	lastCharPool := "0123456789abcdefghijklmnopqrstuvwxyz"
	lastChar := string(lastCharPool[rand.Intn(len(lastCharPool))])

	// 组合：首字符 + 5个星号 + 尾部字符
	return firstChar + "*****" + lastChar
}

// updateRedisCache 更新Redis缓存（最新N条数据，N由配置的display_limit决定）
func (l *PrizeExplosionLogic) updateRedisCache(ctx context.Context, companyID int64, displayLimit int, logData *games.PrizeExplosionLogData) error {
	// 检查 Redis 客户端
	if l.svcCtx == nil || l.svcCtx.Redis == nil {
		return fmt.Errorf("redis client is nil")
	}

	// 默认值校验
	if displayLimit <= 0 {
		displayLimit = 10
	}

	cacheKey := fmt.Sprintf("explosion:list:%d", companyID) // 与C端接口保持一致

	// 将日志数据转换为JSON
	logJSON, err := json.Marshal(logData)
	if err != nil {
		return fmt.Errorf("failed to marshal log data: %v", err)
	}

	// 添加到列表头部
	_, err = l.svcCtx.Redis.Lpush(cacheKey, string(logJSON))
	if err != nil {
		return fmt.Errorf("failed to lpush: %v", err)
	}

	// 只保留最新N条（根据配置的display_limit）
	err = l.svcCtx.Redis.Ltrim(cacheKey, 0, int64(displayLimit-1))
	if err != nil {
		return fmt.Errorf("failed to ltrim: %v", err)
	}

	// 设置过期时间5分钟
	err = l.svcCtx.Redis.Expire(cacheKey, 300)
	if err != nil {
		return fmt.Errorf("failed to set expire: %v", err)
	}

	return nil
}

// sendKafkaMessage 发送Kafka消息（用于WebSocket推送）
func (l *PrizeExplosionLogic) sendKafkaMessage(ctx context.Context, companyID, logID int64, logData *games.PrizeExplosionLogData) error {
	logger := logx.WithContext(ctx)

	// 检查依赖
	if l.svcCtx == nil || l.svcCtx.Kafka == nil {
		return fmt.Errorf("kafka client is nil")
	}
	if logData == nil {
		return fmt.Errorf("logData is nil")
	}

	// 构建消息体
	message := map[string]interface{}{
		"company_id": companyID,
		"log_id":     logID,
		"data": map[string]interface{}{
			"id":             logData.Id,
			"currency":       logData.Currency,
			"game_category":  logData.GameCategory,
			"category_key":   logData.CategoryKey,
			"game_type_key":  logData.GameTypeKey,
			"product_name":   logData.ProductName,
			"game_icon":      logData.GameIcon,
			"prize_amount":   logData.PrizeAmount,
			"masked_account": logData.MaskedAccount, // 添加脱敏账号
			"created_at":     logData.CreatedAt,
		},
	}

	messageJSON, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("failed to marshal message: %v", err)
	}

	// 发送到Kafka
	bkMsg := broker.Message{
		Body: messageJSON,
		Header: map[string]string{
			"company_id": fmt.Sprintf("%d", companyID),
			"log_id":     fmt.Sprintf("%d", logID),
			"shardKey":   fmt.Sprintf("%d", companyID),
		},
	}

	err = l.svcCtx.Kafka.Publish(mqMsg.TopicPrizeExplosionData, &bkMsg)
	if err != nil {
		return fmt.Errorf("failed to publish to kafka: %v", err)
	}

	logger.Infof("[PrizeExplosionGen] ✓ Kafka message sent for company %d, log_id %d", companyID, logID)
	return nil
}

// PrizeExplosionCleanupActivity 爆奖清理Activity
func (l *PrizeExplosionLogic) PrizeExplosionCleanupActivity(ctx context.Context) error {
	logger := logx.WithContext(ctx)

	// 计算1小时前的时间点（毫秒时间戳）
	oneHourAgo := time.Now().Add(-1 * time.Hour)
	beforeTimeMs := oneHourAgo.UnixMilli()
	beforeTime := fmt.Sprintf("%d", beforeTimeMs)

	logger.Infof("[PrizeExplosionCleanup] CleanExplosionLogs req: beforeTime=%s (%s)", beforeTime, oneHourAgo.Format("2006-01-02 15:04:05"))

	// 调用Games RPC清理日志
	cleanResp, err := l.svcCtx.RpcCli.GamesRpcClient().CleanExplosionLogs(ctx, &games.CleanExplosionLogsRequest{
		BeforeTime: beforeTime,
	})

	if err != nil {
		logger.Errorf("[PrizeExplosionCleanup] RPC call failed: %v", err)
		return err
	}

	if cleanResp == nil || cleanResp.BaseResp == nil {
		logger.Errorf("[PrizeExplosionCleanup] cleanResp or BaseResp is nil")
		return fmt.Errorf("cleanup response is nil")
	}

	if cleanResp.BaseResp.Code != svcErr.Success {
		logger.Errorf("[PrizeExplosionCleanup] Cleanup failed: %s", cleanResp.BaseResp.Message)
		return fmt.Errorf("cleanup failed: %s", cleanResp.BaseResp.Message)
	}

	logger.Infof("[PrizeExplosionCleanup] CleanExplosionLogs resp: deleted=%d", cleanResp.DeletedCount)

	return nil
}

// ========== Workflow定义 ==========

// PrizeExplosionGenerationWorkflow 爆奖生成Workflow
func (l *PrizeExplosionLogic) PrizeExplosionGenerationWorkflow(ctx workflow.Context) error {
	logger := workflow.GetLogger(ctx)
	logger.Info("PrizeExplosionGenerationWorkflow started")

	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Minute, // 生成任务5分钟超时
		RetryPolicy:         temporalUtil.DefaultRetryPolicy(),
	})

	err := workflow.ExecuteActivity(ctx, l.PrizeExplosionGenerationActivity).Get(ctx, nil)
	if err != nil {
		logger.Error("PrizeExplosionGenerationWorkflow failed", "error", err)
		return err
	}

	logger.Info("PrizeExplosionGenerationWorkflow completed successfully")
	return nil
}

// PrizeExplosionCleanupWorkflow 爆奖清理Workflow
func (l *PrizeExplosionLogic) PrizeExplosionCleanupWorkflow(ctx workflow.Context) error {
	logger := workflow.GetLogger(ctx)
	logger.Info("PrizeExplosionCleanupWorkflow started")

	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Minute, // 清理任务10分钟超时
		RetryPolicy:         temporalUtil.DefaultRetryPolicy(),
	})

	err := workflow.ExecuteActivity(ctx, l.PrizeExplosionCleanupActivity).Get(ctx, nil)
	if err != nil {
		logger.Error("PrizeExplosionCleanupWorkflow failed", "error", err)
		return err
	}

	logger.Info("PrizeExplosionCleanupWorkflow completed successfully")
	return nil
}

// ========== 启动调度任务 ==========

// StartPrizeExplosionGenerationTask 启动爆奖生成定时任务
func (l *PrizeExplosionLogic) StartPrizeExplosionGenerationTask() error {
	scheduleID := "prize-explosion-generation-schedule"

	// 先尝试获取已存在的 schedule（GetHandle 只返回 handle，不返回 error）
	handle := l.svcCtx.TemporalCli.ScheduleClient().GetHandle(l.ctx, scheduleID)

	// 尝试更新已存在的 schedule（使用 Interval 支持秒级调度）
	updateOptions := client.ScheduleUpdateOptions{
		DoUpdate: func(input client.ScheduleUpdateInput) (*client.ScheduleUpdate, error) {
			input.Description.Schedule.Spec = &client.ScheduleSpec{
				Intervals: []client.ScheduleIntervalSpec{
					{
						Every: 3 * time.Second, // 每3秒检查一次
					},
				},
			}
			return &client.ScheduleUpdate{
				Schedule: &input.Description.Schedule,
			}, nil
		},
	}

	err := handle.Update(l.ctx, updateOptions)
	if err == nil {
		// 更新成功，说明 schedule 已存在
		logx.Infof("PrizeExplosionGenerationTask schedule already exists, updated successfully with interval: 3 seconds")
		return nil
	}

	// 更新失败，说明 schedule 不存在，创建新的
	logx.Infof("Schedule does not exist, creating new one...")

	// 使用 Interval 支持秒级调度（每3秒检查一次，实际生成由Redis闸门控制）
	options := client.ScheduleOptions{
		ID: scheduleID,
		Spec: client.ScheduleSpec{
			Intervals: []client.ScheduleIntervalSpec{
				{
					Every: 3 * time.Second, // 每3秒检查一次（实际生成由Redis闸门控制，配置间隔30~60秒）
				},
			},
		},
		Action: &client.ScheduleWorkflowAction{
			TaskQueue:                PrizeExplosionGenerationWorkflowQueue,
			Workflow:                 l.PrizeExplosionGenerationWorkflow,
			WorkflowExecutionTimeout: 10 * time.Minute,
			WorkflowRunTimeout:       10 * time.Minute,
			WorkflowTaskTimeout:      time.Minute,
			RetryPolicy:              temporalUtil.DefaultRetryPolicy(),
		},
	}

	handle, err = l.svcCtx.TemporalCli.ScheduleClient().Create(l.ctx, options)
	if err != nil {
		// 如果创建失败且是因为已存在（并发场景），再次尝试更新
		if contains(err.Error(), "already exists") || contains(err.Error(), "already registered") {
			logx.Infof("Schedule already exists during create (race condition), attempting to update...")
			retryHandle := l.svcCtx.TemporalCli.ScheduleClient().GetHandle(l.ctx, scheduleID)

			if updateErr := retryHandle.Update(l.ctx, updateOptions); updateErr != nil {
				logx.Errorf("Failed to update schedule after create conflict: %v", updateErr)
				return updateErr
			}

			logx.Infof("PrizeExplosionGenerationTask schedule updated (after create conflict) with interval: 3 seconds")
			return nil
		}

		logx.Errorf("Failed to create PrizeExplosionGenerationTask schedule: %v", err)
		return err
	}

	logx.Infof("PrizeExplosionGenerationTask schedule created successfully: %s (interval: 3 seconds)", handle.GetID())
	return nil
}

// StartPrizeExplosionCleanupTask 启动爆奖清理定时任务
func (l *PrizeExplosionLogic) StartPrizeExplosionCleanupTask() error {
	scheduleID := "prize-explosion-cleanup-schedule"

	// 先尝试获取已存在的 schedule（GetHandle 只返回 handle，不返回 error）
	handle := l.svcCtx.TemporalCli.ScheduleClient().GetHandle(l.ctx, scheduleID)

	// 尝试更新已存在的 schedule
	updateOptions := client.ScheduleUpdateOptions{
		DoUpdate: func(input client.ScheduleUpdateInput) (*client.ScheduleUpdate, error) {
			input.Description.Schedule.Spec = &client.ScheduleSpec{
				CronExpressions: []string{l.svcCtx.Config.CronjobInterval.PrizeExplosionCleanupInterval},
			}
			return &client.ScheduleUpdate{
				Schedule: &input.Description.Schedule,
			}, nil
		},
	}

	err := handle.Update(l.ctx, updateOptions)
	if err == nil {
		// 更新成功，说明 schedule 已存在
		logx.Infof("PrizeExplosionCleanupTask schedule already exists, updated successfully with cron: %s", l.svcCtx.Config.CronjobInterval.PrizeExplosionCleanupInterval)
		return nil
	}

	// 更新失败，说明 schedule 不存在，创建新的
	logx.Infof("Schedule does not exist, creating new one...")

	options := client.ScheduleOptions{
		ID: scheduleID,
		Spec: client.ScheduleSpec{
			CronExpressions: []string{l.svcCtx.Config.CronjobInterval.PrizeExplosionCleanupInterval},
		},
		Action: &client.ScheduleWorkflowAction{
			TaskQueue:                PrizeExplosionCleanupWorkflowQueue,
			Workflow:                 l.PrizeExplosionCleanupWorkflow,
			WorkflowExecutionTimeout: 15 * time.Minute,
			WorkflowRunTimeout:       15 * time.Minute,
			WorkflowTaskTimeout:      time.Minute,
			RetryPolicy:              temporalUtil.DefaultRetryPolicy(),
		},
	}

	handle, err = l.svcCtx.TemporalCli.ScheduleClient().Create(l.ctx, options)
	if err != nil {
		// 如果创建失败且是因为已存在（并发场景），再次尝试更新
		if contains(err.Error(), "already exists") || contains(err.Error(), "already registered") {
			logx.Infof("Schedule already exists during create (race condition), attempting to update...")
			retryHandle := l.svcCtx.TemporalCli.ScheduleClient().GetHandle(l.ctx, scheduleID)

			if updateErr := retryHandle.Update(l.ctx, updateOptions); updateErr != nil {
				logx.Errorf("Failed to update schedule after create conflict: %v", updateErr)
				return updateErr
			}

			logx.Infof("PrizeExplosionCleanupTask schedule updated (after create conflict) with cron: %s", l.svcCtx.Config.CronjobInterval.PrizeExplosionCleanupInterval)
			return nil
		}

		logx.Errorf("Failed to create PrizeExplosionCleanupTask schedule: %v", err)
		return err
	}

	logx.Infof("PrizeExplosionCleanupTask schedule created successfully: %s", handle.GetID())
	return nil
}

// contains 检查字符串是否包含子串（忽略大小写）
func contains(s, substr string) bool {
	return strings.Contains(strings.ToLower(s), strings.ToLower(substr))
}

// StartPrizeExplosionTasks 启动所有爆奖相关的定时任务
func StartPrizeExplosionTasks(ctx *svc.ServiceContext) {
	logic := NewPrizeExplosionLogic(ctx)

	// 启动爆奖生成任务
	if err := logic.StartPrizeExplosionGenerationTask(); err != nil {
		logx.Errorf("Failed to start PrizeExplosionGenerationTask: %v", err)
	} else {
		logx.Infof("PrizeExplosionGenerationTask started with interval: 3 seconds")
	}

	// 启动爆奖清理任务
	if err := logic.StartPrizeExplosionCleanupTask(); err != nil {
		logx.Errorf("Failed to start PrizeExplosionCleanupTask: %v", err)
	} else {
		logx.Infof("PrizeExplosionCleanupTask started with schedule: %s", ctx.Config.CronjobInterval.PrizeExplosionCleanupInterval)
	}

	logx.Info("All PrizeExplosion Temporal tasks initialization completed")
}
