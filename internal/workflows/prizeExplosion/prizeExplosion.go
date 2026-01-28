package prizeExplosion

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"runtime"
	"strings"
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

	logger.Info("[PrizeExplosionGen] === Generation activity started ===")

	// 检查关键依赖
	if l.svcCtx == nil {
		logger.Error("[PrizeExplosionGen] ✗ svcCtx is nil")
		return fmt.Errorf("svcCtx is nil")
	}
	logger.Info("[PrizeExplosionGen] Dependencies check passed")

	startTime := time.Now()

	// 1. 查询所有爆奖配置（CompanyId=0表示查询所有公司）
	// 注意：IsEnabled字段已废弃，不再过滤，由后续代码根据H5AppEnabled/PcEnabled判断是否启用
	logger.Info("[PrizeExplosionGen] Calling GetPrizeExplosionConfigList RPC (companyId=0, page=1, pageSize=1000)")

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
		logger.Errorf("[PrizeExplosionGen] ✗ RPC call failed: %v", err)
		return err
	}

	logger.Infof("[PrizeExplosionGen] RPC call succeeded, response code: %d", configListResp.BaseResp.Code)
	if configListResp.BaseResp.Code != svcErr.Success {
		logger.Errorf("[PrizeExplosionGen] ✗ Get config list failed with code %d: %s", configListResp.BaseResp.Code, configListResp.BaseResp.Message)
		return fmt.Errorf("get config list failed: %s", configListResp.BaseResp.Message)
	}

	// 检查响应数据
	if configListResp == nil || configListResp.List == nil {
		logger.Debugf("[PrizeExplosionGen] ⚠ No configs returned (resp is nil or list is nil), skip generation")
		return nil
	}

	logger.Infof("[PrizeExplosionGen] Received %d total configs from RPC, filtering by H5/PC enabled status", len(configListResp.List))

	// 筛选出至少有一个端启用的配置（H5/APP 或 PC）
	enabledConfigs := make([]*games.PrizeExplosionConfigData, 0)
	disabledCount := 0
	for idx, config := range configListResp.List {
		if config == nil {
			logger.Debugf("[PrizeExplosionGen] Config at index %d is nil in list", idx)
			continue // 跳过nil元素
		}
		// 至少一个端启用（H5/APP 或 PC）
		if config.H5AppEnabled == 1 || config.PcEnabled == 1 {
			enabledConfigs = append(enabledConfigs, config)
			logger.Infof("[PrizeExplosionGen] Config %d (company=%d) is ENABLED: h5=%d, pc=%d",
				config.Id, config.CompanyId, config.H5AppEnabled, config.PcEnabled)
		} else {
			disabledCount++
			logger.Infof("[PrizeExplosionGen] Config %d (company=%d) is DISABLED: h5=%d, pc=%d",
				config.Id, config.CompanyId, config.H5AppEnabled, config.PcEnabled)
		}
	}

	logger.Infof("[PrizeExplosionGen] Filter result: %d enabled, %d disabled out of %d total",
		len(enabledConfigs), disabledCount, len(configListResp.List))

	if len(enabledConfigs) == 0 {
		logger.Debugf("[PrizeExplosionGen] ⚠ No configs with enabled platforms found, skip generation")
		return nil
	}

	logger.Infof("[PrizeExplosionGen] ✓ Found %d configs with enabled platforms, starting processing loop", len(enabledConfigs))

	// 2. 遍历每个配置，判断是否需要生成
	generatedCount := 0
	skippedCount := 0
	failedCount := 0

	for idx, config := range enabledConfigs {
		if config == nil {
			logger.Debugf("[PrizeExplosionGen] Config at index %d is nil, skipping", idx)
			continue // 跳过nil元素
		}

		logger.Infof("[PrizeExplosionGen] Processing config %d/%d: company_id=%d, config_id=%d, h5_enabled=%d, pc_enabled=%d",
			idx+1, len(enabledConfigs), config.CompanyId, config.Id, config.H5AppEnabled, config.PcEnabled)

		// 2.1 判断是否到达生成时间
		logger.Infof("[PrizeExplosionGen] Checking generation time for company %d (interval_min=%d, interval_max=%d)",
			config.CompanyId, config.GenerationIntervalMin, config.GenerationIntervalMax)

		shouldGenerate, err := l.shouldGenerateNow(ctx, config)
		if err != nil {
			logger.Errorf("[PrizeExplosionGen] ✗ Failed to check generation time for company %d: %v", config.CompanyId, err)
			failedCount++
			continue
		}

		if !shouldGenerate {
			logger.Infof("[PrizeExplosionGen] ⊘ Skipping company %d: not enough time elapsed since last generation", config.CompanyId)
			skippedCount++
			continue
		}

		logger.Infof("[PrizeExplosionGen] ✓ Company %d passed time check, attempting to acquire lock", config.CompanyId)

		// 2.2 尝试获取分布式锁
		lockKey := fmt.Sprintf("explosion:lock:company_%d", config.CompanyId)
		lockValue := fmt.Sprintf("cronjob_%d", time.Now().UnixNano())

		logger.Infof("[PrizeExplosionGen] Attempting to acquire lock for company %d (key=%s)", config.CompanyId, lockKey)
		locked, err := l.acquireLock(ctx, lockKey, lockValue, 30)
		if err != nil {
			logger.Errorf("[PrizeExplosionGen] ✗ Failed to acquire lock for company %d: %v", config.CompanyId, err)
			failedCount++
			continue
		}

		if !locked {
			logger.Infof("[PrizeExplosionGen] ⊘ Failed to acquire lock for company %d, skip (another instance is generating)", config.CompanyId)
			skippedCount++
			continue
		}

		logger.Infof("[PrizeExplosionGen] ✓ Lock acquired for company %d, starting generation", config.CompanyId)

		// 使用匿名函数确保锁立即释放（避免defer在for循环内累积）
		func() {
			defer func() {
				logger.Infof("[PrizeExplosionGen] Releasing lock for company %d", config.CompanyId)
				l.releaseLock(ctx, lockKey, lockValue)
			}()

			// 2.3 执行生成逻辑
			logger.Infof("[PrizeExplosionGen] Calling generateSingleLog for company %d", config.CompanyId)
			if err := l.generateSingleLog(ctx, config); err != nil {
				logger.Errorf("[PrizeExplosionGen] ✗ Failed to generate for company %d: %v", config.CompanyId, err)
				failedCount++
				return
			}

			logger.Infof("[PrizeExplosionGen] ✓ Successfully generated log for company %d", config.CompanyId)

			// 2.4 更新Redis中的上次生成时间（注意：已经在 generateSingleLog 内部更新，这里保留作为兜底）
			// updateLastGenerationTime 已经在 generateSingleLog 函数内部调用

			generatedCount++
		}()
	}

	logger.Infof("[PrizeExplosionGen] Loop completed, preparing final summary")

	duration := time.Since(startTime)
	logger.Infof("[PrizeExplosionGen] === Task completed: generated=%d, skipped=%d, failed=%d, duration=%v ===",
		generatedCount, skippedCount, failedCount, duration)

	return nil
}

// shouldGenerateNow 判断是否应该生成（根据上次生成时间和配置的间隔）
func (l *PrizeExplosionLogic) shouldGenerateNow(ctx context.Context, config *games.PrizeExplosionConfigData) (bool, error) {
	logger := logx.WithContext(ctx)
	lastGenTimeKey := fmt.Sprintf("explosion:last_gen_time:%d", config.CompanyId)

	// 检查 Redis 客户端
	if l.svcCtx == nil || l.svcCtx.Redis == nil {
		logger.Errorf("[PrizeExplosionGen] Redis client is nil, allowing generation by default")
		return true, nil // 如果 Redis 不可用，允许生成
	}

	// 从Redis获取上次生成时间（Unix时间戳）
	logger.Infof("[PrizeExplosionGen] shouldGenerateNow: reading Redis key=%s", lastGenTimeKey)
	lastGenTimeStr, err := l.svcCtx.Redis.Get(lastGenTimeKey)
	if err != nil && err.Error() != "redis: nil" {
		// Redis错误（非key不存在）
		logger.Errorf("[PrizeExplosionGen] Redis error when getting last gen time for company %d (key=%s): %v", config.CompanyId, lastGenTimeKey, err)
		return false, fmt.Errorf("failed to get last generation time from redis: %v", err)
	}

	logger.Infof("[PrizeExplosionGen] shouldGenerateNow: Redis.Get returned value='%s', err=%v", lastGenTimeStr, err)

	if lastGenTimeStr == "" {
		// 第一次生成，应该生成
		logger.Infof("[PrizeExplosionGen] No last generation time found for company %d (key=%s), allowing generation (first time)", config.CompanyId, lastGenTimeKey)
		return true, nil
	}

	// 解析上次生成时间
	var lastGenTime int64
	if _, err := fmt.Sscanf(lastGenTimeStr, "%d", &lastGenTime); err != nil {
		// 解析失败，认为应该生成
		logger.Debugf("[PrizeExplosionGen] Failed to parse last gen time for company %d (value=%s), allowing generation", config.CompanyId, lastGenTimeStr)
		return true, nil
	}

	// 获取上次使用的间隔时间
	lastIntervalKey := fmt.Sprintf("explosion:last_interval:%d", config.CompanyId)
	lastIntervalStr, _ := l.svcCtx.Redis.Get(lastIntervalKey)
	
	var requiredInterval int64
	if lastIntervalStr != "" {
		if _, err := fmt.Sscanf(lastIntervalStr, "%d", &requiredInterval); err != nil {
			// 解析失败，使用配置的最小间隔
			requiredInterval = int64(config.GenerationIntervalMin)
			logger.Infof("[PrizeExplosionGen] Failed to parse last interval, using min: %ds", requiredInterval)
		} else {
			logger.Infof("[PrizeExplosionGen] Using last saved interval: %ds", requiredInterval)
		}
	} else {
		// 没有保存的间隔，使用配置的最小间隔
		requiredInterval = int64(config.GenerationIntervalMin)
		logger.Infof("[PrizeExplosionGen] No last interval found, using min: %ds", requiredInterval)
	}

	// 计算时间差
	now := time.Now().Unix()
	timeDiff := now - lastGenTime

	// 判断是否达到上次设定的生成间隔
	shouldGenerate := timeDiff >= requiredInterval

	if shouldGenerate {
		logger.Infof("[PrizeExplosionGen] ✓ Time check passed for company %d: timeDiff=%ds >= requiredInterval=%ds (lastGenTime=%d, now=%d)",
			config.CompanyId, timeDiff, requiredInterval, lastGenTime, now)
	} else {
		logger.Infof("[PrizeExplosionGen] ⊘ Time check failed for company %d: timeDiff=%ds < requiredInterval=%ds (need to wait %ds more)",
			config.CompanyId, timeDiff, requiredInterval, requiredInterval-timeDiff)
	}

	return shouldGenerate, nil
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

// updateLastGenerationTime 更新上次生成时间和间隔到Redis
func (l *PrizeExplosionLogic) updateLastGenerationTime(ctx context.Context, companyID int64, intervalSeconds int32) error {
	logger := logx.WithContext(ctx)

	// 检查 Redis 客户端
	if l.svcCtx == nil || l.svcCtx.Redis == nil {
		return fmt.Errorf("redis client is nil")
	}

	nowUnix := time.Now().Unix()
	
	// 保存上次生成时间
	timeKey := fmt.Sprintf("explosion:last_gen_time:%d", companyID)
	timeValue := fmt.Sprintf("%d", nowUnix)
	
	// 保存上次使用的间隔（用于下次判断）
	intervalKey := fmt.Sprintf("explosion:last_interval:%d", companyID)
	intervalValue := fmt.Sprintf("%d", intervalSeconds)

	logger.Infof("[PrizeExplosionGen] updateLastGenerationTime: setting Redis keys for company %d: time=%d, interval=%ds", companyID, nowUnix, intervalSeconds)

	// 设置生成时间（永不过期）
	if err := l.svcCtx.Redis.Set(timeKey, timeValue); err != nil {
		logger.Errorf("[PrizeExplosionGen] updateLastGenerationTime: Failed to set time key: %v", err)
		return fmt.Errorf("failed to update last generation time: %v", err)
	}
	
	// 设置间隔时间（永不过期）
	if err := l.svcCtx.Redis.Set(intervalKey, intervalValue); err != nil {
		logger.Errorf("[PrizeExplosionGen] updateLastGenerationTime: Failed to set interval key: %v", err)
		return fmt.Errorf("failed to update last interval: %v", err)
	}

	logger.Infof("[PrizeExplosionGen] updateLastGenerationTime: Redis.Set succeeded for company %d (time=%d, interval=%ds)", companyID, nowUnix, intervalSeconds)
	return nil
}

// generateSingleLog 为单个配置生成一条爆奖日志
func (l *PrizeExplosionLogic) generateSingleLog(ctx context.Context, config *games.PrizeExplosionConfigData) (err error) {
	logger := logx.WithContext(ctx)

	// 添加 panic recovery 保护
	defer func() {
		if r := recover(); r != nil {
			logger.Errorf("[PrizeExplosionGen] ✗✗✗ PANIC in generateSingleLog for company %d: %v", config.CompanyId, r)
			err = fmt.Errorf("panic in generateSingleLog: %v", r)
		}
	}()

	logger.Infof("[PrizeExplosionGen] Starting generateSingleLog for company %d, config %d", config.CompanyId, config.Id)

	// 检查config
	if config == nil {
		return fmt.Errorf("config is nil")
	}

	// 1. 随机选择币种（尽量避免与上次重复）
	if len(config.CurrencyTypes) == 0 {
		logger.Errorf("[PrizeExplosionGen] No currency types configured for company %d", config.CompanyId)
		return fmt.Errorf("no currency types configured for company %d", config.CompanyId)
	}

	// 从 Redis 获取上次使用的币种
	lastCurrencyKey := fmt.Sprintf("explosion:last_currency:%d", config.CompanyId)
	var lastCurrency string
	if l.svcCtx != nil && l.svcCtx.Redis != nil {
		lastCurrency, _ = l.svcCtx.Redis.Get(lastCurrencyKey)
	}

	var randomCurrency string
	if len(config.CurrencyTypes) > 1 && lastCurrency != "" {
		// 如果有多个币种且知道上次的币种，尽量选择不同的
		maxAttempts := 5
		for i := 0; i < maxAttempts; i++ {
			randomCurrency = config.CurrencyTypes[rand.Intn(len(config.CurrencyTypes))]
			if randomCurrency != lastCurrency {
				break
			}
		}
	} else {
		// 只有一个币种或第一次，随机选择
		randomCurrency = config.CurrencyTypes[rand.Intn(len(config.CurrencyTypes))]
	}

	logger.Infof("[PrizeExplosionGen] Selected currency: %s (from %d options, last: %s)", randomCurrency, len(config.CurrencyTypes), lastCurrency)

	// 2. 随机选择游戏（避免与上次重复）
	if len(config.GameTypes) == 0 {
		logger.Errorf("[PrizeExplosionGen] No game types configured for company %d", config.CompanyId)
		return fmt.Errorf("no game types configured for company %d", config.CompanyId)
	}

	logger.Infof("[PrizeExplosionGen] Selecting random game from %d options", len(config.GameTypes))
	selectedGame, err := l.selectRandomGame(ctx, config)
	if err != nil {
		logger.Errorf("[PrizeExplosionGen] Failed to select game: %v", err)
		return fmt.Errorf("failed to select game: %v", err)
	}
	logger.Infof("[PrizeExplosionGen] Selected game: category=%s, gameType=%s", selectedGame.CategoryKey, selectedGame.GameTypeKey)

	// 3. 根据 categoryKey 和 gameTypeKey 查询游戏完整信息
	logger.Infof("[PrizeExplosionGen] Querying game info for category=%s, gameType=%s", selectedGame.CategoryKey, selectedGame.GameTypeKey)
	gameInfo, err := l.queryGameInfo(ctx, config.CompanyId, selectedGame)
	if err != nil {
		logger.Errorf("[PrizeExplosionGen] Failed to query game info: %v, use defaults", err)
	}
	logger.Infof("[PrizeExplosionGen] queryGameInfo returned: gameInfo=%v, err=%v", gameInfo != nil, err)

	// 使用查询到的信息或默认值（添加nil保护）
	gameCategory := ""
	productName := ""
	gameIcon := ""

	if gameInfo != nil {
		gameCategory = gameInfo.GameCategoryName
		productName = gameInfo.GameTypeName
		gameIcon = gameInfo.GameIcon
		logger.Infof("[PrizeExplosionGen] Game info from RPC: category=%s, product=%s, icon=%s", gameCategory, productName, gameIcon)
	} else {
		logger.Debugf("[PrizeExplosionGen] gameInfo is nil, using defaults")
	}

	if gameCategory == "" {
		gameCategory = l.getGameCategoryName(selectedGame.CategoryKey)
		logger.Infof("[PrizeExplosionGen] Using default category: %s", gameCategory)
	}
	if productName == "" {
		productName = fmt.Sprintf("游戏-%s", selectedGame.GameTypeKey)
		logger.Infof("[PrizeExplosionGen] Using default product name: %s", productName)
	}

	logger.Infof("[PrizeExplosionGen] Game info resolved: category=%s, product=%s, hasIcon=%v", gameCategory, productName, gameIcon != "")

	// 4. 查询真实最大输赢（调用Reports RPC）
	logger.Infof("[PrizeExplosionGen] Querying real max win for company=%d, game=%s/%s, currency=%s",
		config.CompanyId, selectedGame.CategoryKey, selectedGame.GameTypeKey, randomCurrency)
	realMaxWin := 0.0
	maskedAccount := "" // 玩家账号脱敏
	realMaxWinResp, err := l.queryRealMaxWin(ctx, config.CompanyId, selectedGame, randomCurrency)
	if err != nil {
		logger.Errorf("[PrizeExplosionGen] Failed to query real max win: %v, use 0", err)
		realMaxWin = 0.0
	} else if realMaxWinResp != nil && realMaxWinResp.MaxWinAmount > 0 {
		realMaxWin = realMaxWinResp.MaxWinAmount
		// 获取玩家账号并脱敏（显示前3后2，中间*）
		if realMaxWinResp.Account != "" {
			maskedAccount = maskAccount(realMaxWinResp.Account)
			logger.Infof("[PrizeExplosionGen] Real max win from Reports: %.2f, account: %s", realMaxWin, maskedAccount)
		}
	} else {
		logger.Infof("[PrizeExplosionGen] No real max win data, will use config range")
	}
	
	// 如果没有真实账号，生成一个假的脱敏账号
	if maskedAccount == "" {
		maskedAccount = generateFakeMaskedAccount()
		logger.Infof("[PrizeExplosionGen] Generated fake masked account: %s", maskedAccount)
	}

	// 5. 计算派奖金额
	prizeAmount := l.calculatePrizeAmount(realMaxWin, config.PrizeAmountMin, config.PrizeAmountMax)
	logger.Infof("[PrizeExplosionGen] Calculated prize amount: %.2f (realMaxWin=%.2f, min=%.2f, max=%.2f)",
		prizeAmount, realMaxWin, config.PrizeAmountMin, config.PrizeAmountMax)

	// 6. 随机生成间隔
	generationInterval := l.randomInt32(config.GenerationIntervalMin, config.GenerationIntervalMax)
	logger.Infof("[PrizeExplosionGen] Random generation interval: %ds (range: %d-%d)",
		generationInterval, config.GenerationIntervalMin, config.GenerationIntervalMax)

	// 7. 调用Games RPC保存日志
	logger.Infof("[PrizeExplosionGen] Calling SavePrizeExplosionLog RPC for company %d", config.CompanyId)
	saveResp, err := l.svcCtx.RpcCli.GamesRpcClient().SavePrizeExplosionLog(ctx, &games.SavePrizeExplosionLogRequest{
		ConfigId:           config.Id,
		CompanyId:          config.CompanyId,
		Currency:           randomCurrency,
		GameCategory:       gameCategory,
		CategoryKey:        selectedGame.CategoryKey,
		GameTypeKey:        selectedGame.GameTypeKey,
		ProductName:        productName,
		GameIcon:           gameIcon,
		PrizeAmount:        prizeAmount,
		GenerationInterval: generationInterval,
		MaskedAccount:      maskedAccount, // 传递脱敏账号
		Remark:             fmt.Sprintf("真实最大输赢: %.2f", realMaxWin),
	})

	if err != nil {
		logger.Errorf("[PrizeExplosionGen] ✗ RPC call failed: %v", err)
		return err
	}

	logger.Infof("[PrizeExplosionGen] RPC call succeeded, checking response code")
	if saveResp.BaseResp.Code != svcErr.Success {
		logger.Errorf("[PrizeExplosionGen] ✗ Save log failed with code %d: %s", saveResp.BaseResp.Code, saveResp.BaseResp.Message)
		return fmt.Errorf("save log failed: %s", saveResp.BaseResp.Message)
	}

	// 检查saveResp和LogData
	if saveResp == nil || saveResp.LogData == nil {
		logger.Errorf("[PrizeExplosionGen] ✗ SaveResp or LogData is nil for company %d", config.CompanyId)
		return fmt.Errorf("invalid save response")
	}

	logID := saveResp.LogId
	logger.Infof("[PrizeExplosionGen] ✓ Log saved successfully with ID: %d", logID)

	// 8. 更新Redis缓存（提升查询性能）
	logger.Infof("[PrizeExplosionGen] Updating Redis cache for company %d", config.CompanyId)
	if err := l.updateRedisCache(ctx, config.CompanyId, int(config.DisplayLimit), saveResp.LogData); err != nil {
		logger.Errorf("[PrizeExplosionGen] ⚠ Failed to update redis cache: %v (non-critical)", err)
		// 不影响主流程
	} else {
		logger.Infof("[PrizeExplosionGen] ✓ Redis cache updated")
	}

	// 9. 发送Kafka消息（用于WebSocket推送）
	logger.Infof("[PrizeExplosionGen] Sending Kafka message for log %d", logID)
	if err := l.sendKafkaMessage(ctx, config.CompanyId, logID, saveResp.LogData); err != nil {
		logger.Errorf("[PrizeExplosionGen] ⚠ Failed to send kafka message: %v (non-critical)", err)
		// 不影响主流程
	} else {
		logger.Infof("[PrizeExplosionGen] ✓ Kafka message sent")
	}

	// 10. 保存本次选择的游戏和币种到 Redis，供下次避免重复使用
	if l.svcCtx != nil && l.svcCtx.Redis != nil {
		// 保存游戏
		lastGameKey := fmt.Sprintf("explosion:last_game:%d", config.CompanyId)
		lastGameValue := fmt.Sprintf("%s|%s", selectedGame.CategoryKey, selectedGame.GameTypeKey)
		if err := l.svcCtx.Redis.Setex(lastGameKey, lastGameValue, 3600); err != nil {
			logger.Errorf("[PrizeExplosionGen] ⚠ Failed to save last game to Redis: %v (non-critical)", err)
		} else {
			logger.Infof("[PrizeExplosionGen] ✓ Saved last game to Redis: %s=%s", lastGameKey, lastGameValue)
		}

		// 保存币种
		lastCurrencyKey := fmt.Sprintf("explosion:last_currency:%d", config.CompanyId)
		if err := l.svcCtx.Redis.Setex(lastCurrencyKey, randomCurrency, 3600); err != nil {
			logger.Errorf("[PrizeExplosionGen] ⚠ Failed to save last currency to Redis: %v (non-critical)", err)
		} else {
			logger.Infof("[PrizeExplosionGen] ✓ Saved last currency to Redis: %s=%s", lastCurrencyKey, randomCurrency)
		}
	}

	// 11. 更新上次生成时间和本次使用的间隔到 Redis
	if err := l.updateLastGenerationTime(ctx, config.CompanyId, generationInterval); err != nil {
		logger.Errorf("[PrizeExplosionGen] ⚠ Failed to update last generation time: %v (non-critical)", err)
	}

	// 计算下次生成时间（使用本次随机的间隔）
	nextGenTime := time.Now().Unix() + int64(generationInterval)
	nextGenTimeStr := time.Unix(nextGenTime, 0).Format("2006-01-02 15:04:05")

	logger.Infof("[PrizeExplosionGen] ✓✓✓ Successfully generated log %d for company %d: %.2f %s @ %s/%s ✓✓✓",
		logID, config.CompanyId, prizeAmount, randomCurrency, selectedGame.CategoryKey, selectedGame.GameTypeKey)
	logger.Infof("[PrizeExplosionGen] 📅 Next generation for company %d will be allowed after: %s (THIS interval: %ds)",
		config.CompanyId, nextGenTimeStr, generationInterval)

	return nil
}

// selectRandomGame 随机选择游戏（避免与上次重复）
func (l *PrizeExplosionLogic) selectRandomGame(ctx context.Context, config *games.PrizeExplosionConfigData) (*games.GameTypeConfigMessage, error) {
	logger := logx.WithContext(ctx)

	gameTypes := config.GameTypes
	if len(gameTypes) == 0 {
		return nil, fmt.Errorf("no game types available")
	}

	// 从 Redis 获取上次选择的游戏（避免数据库查询延迟）
	lastGameKey := fmt.Sprintf("explosion:last_game:%d", config.CompanyId)
	var lastGameTypeKey string

	if l.svcCtx != nil && l.svcCtx.Redis != nil {
		lastGameTypeKey, _ = l.svcCtx.Redis.Get(lastGameKey)
		logger.Infof("[PrizeExplosionGen] Last game from Redis (key=%s): %s", lastGameKey, lastGameTypeKey)
	}

	// 如果只有一个游戏，直接返回
	if len(gameTypes) == 1 {
		if gameTypes[0] == nil {
			return nil, fmt.Errorf("game type is nil")
		}
		logger.Infof("[PrizeExplosionGen] Only one game available: %s", gameTypes[0].GameTypeKey)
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
			logger.Infof("[PrizeExplosionGen] Selected game: %s/%s (attempt %d, different from last: %s)",
				selectedGame.CategoryKey, selectedGame.GameTypeKey, i+1, lastGameTypeKey)
			return selectedGame, nil
		}
	}

	// 如果10次都重复，检查selectedGame
	if selectedGame == nil {
		return nil, fmt.Errorf("no valid game found after %d attempts", maxAttempts)
	}

	// 如果10次都重复，使用最后一次随机的
	logger.Infof("[PrizeExplosionGen] ⚠ Could not avoid duplicate game after %d attempts, using: %s/%s",
		maxAttempts, selectedGame.CategoryKey, selectedGame.GameTypeKey)
	return selectedGame, nil
}

// queryGameInfo 查询游戏信息（调用Games RPC）
func (l *PrizeExplosionLogic) queryGameInfo(ctx context.Context, companyID int64, selectedGame *games.GameTypeConfigMessage) (*GameInfoResult, error) {
	logger := logx.WithContext(ctx)
	logger.Infof("[PrizeExplosionGen] queryGameInfo: calling GetGameManageList RPC for category=%s, gameType=%s, company=%d",
		selectedGame.CategoryKey, selectedGame.GameTypeKey, companyID)

	// 调用Games RPC查询游戏管理信息
	resp, err := l.svcCtx.RpcCli.GamesRpcClient().GetGameManageList(ctx, &games.GetGameManageListRequest{
		CategoryKey: selectedGame.CategoryKey,
		TypeKey:     selectedGame.GameTypeKey,
		CompanyId:   companyID,
		Pagination: &games.Pagination{
			Page:     1,
			PageSize: 1,
		},
	})

	if err != nil {
		logger.Errorf("[PrizeExplosionGen] queryGameInfo: RPC call failed: %v", err)
		return &GameInfoResult{}, nil // 返回空结果而不是 nil
	}

	logger.Infof("[PrizeExplosionGen] queryGameInfo: RPC call succeeded, checking response")

	// 检查 resp 是否为 nil
	if resp == nil {
		logger.Errorf("[PrizeExplosionGen] queryGameInfo: response is nil")
		return &GameInfoResult{}, nil // 返回空结果而不是 nil
	}

	if resp.BaseResp != nil && resp.BaseResp.Code != 0 {
		logger.Errorf("[PrizeExplosionGen] queryGameInfo: RPC returned error code %d: %s", resp.BaseResp.Code, resp.BaseResp.Message)
		return &GameInfoResult{}, nil // 返回空结果而不是 nil
	}

	// 提取游戏信息
	logger.Infof("[PrizeExplosionGen] queryGameInfo: extracting game info from response (list length=%d)", len(resp.List))
	result := &GameInfoResult{}

	if len(resp.List) > 0 {
		logger.Infof("[PrizeExplosionGen] queryGameInfo: found game data in response")
		gameManage := resp.List[0]
		// 检查nil
		if gameManage == nil {
			logger.Infof("[PrizeExplosionGen] queryGameInfo: gameManage is nil, returning empty result")
			return result, nil
		}

		logger.Infof("[PrizeExplosionGen] queryGameInfo: extracting fields - category=%s, type=%s",
			gameManage.GameCategoryName, gameManage.GameTypeName)
		result.GameCategoryName = gameManage.GameCategoryName
		result.GameTypeName = gameManage.GameTypeName

		// 优先使用多语言缩略图（中文），否则使用默认缩略图
		if gameManage.MultiThumb != nil {
			logger.Infof("[PrizeExplosionGen] queryGameInfo: processing MultiThumb (count=%d)", len(gameManage.MultiThumb))
			if zhThumb, ok := gameManage.MultiThumb["zh"]; ok && zhThumb != "" {
				result.GameIcon = zhThumb
				logger.Infof("[PrizeExplosionGen] queryGameInfo: using zh thumb")
			} else if len(gameManage.MultiThumb) > 0 {
				// 使用第一个可用的缩略图
				for lang, thumb := range gameManage.MultiThumb {
					if thumb != "" {
						result.GameIcon = thumb
						logger.Infof("[PrizeExplosionGen] queryGameInfo: using %s thumb", lang)
						break
					}
				}
			}
		}

		// 如果多语言图没有，使用默认thumb
		if result.GameIcon == "" && gameManage.Thumb != "" {
			result.GameIcon = gameManage.Thumb
			logger.Infof("[PrizeExplosionGen] queryGameInfo: using default Thumb")
		}

		logger.Infof("[PrizeExplosionGen] queryGameInfo: extraction complete - hasIcon=%v", result.GameIcon != "")
	} else {
		logger.Infof("[PrizeExplosionGen] queryGameInfo: no game data found in response, returning empty result")
	}

	logger.Infof("[PrizeExplosionGen] queryGameInfo: returning result - category=%s, type=%s, hasIcon=%v",
		result.GameCategoryName, result.GameTypeName, result.GameIcon != "")
	return result, nil
}

// queryRealMaxWin 查询真实最大输赢数据（调用Reports RPC）
func (l *PrizeExplosionLogic) queryRealMaxWin(ctx context.Context, companyID int64, selectedGame *games.GameTypeConfigMessage, currency string) (*reports.GetMaxWinByCompanyResponse, error) {
	logger := logx.WithContext(ctx)

	// 调用Reports RPC
	resp, err := l.svcCtx.RpcCli.ReportRpcClient().GetMaxWinByCompany(ctx, &reports.GetMaxWinByCompanyRequest{
		CompanyId:      companyID,
		Currency:       currency,
		CategoryKey:    selectedGame.CategoryKey,
		GameTypeKey:    selectedGame.GameTypeKey,
		TimeRangeHours: 24, // 查询最近24小时
	})

	if err != nil {
		logger.Errorf("[PrizeExplosionGen] queryRealMaxWin: RPC call failed: %v", err)
		return nil, fmt.Errorf("RPC call failed: %v", err)
	}

	// 检查 resp 是否为 nil
	if resp == nil {
		logger.Debugf("[PrizeExplosionGen] queryRealMaxWin: response is nil")
		return nil, fmt.Errorf("response is nil")
	}

	if resp.BaseResp != nil && resp.BaseResp.Code != 0 {
		logger.Errorf("[PrizeExplosionGen] queryRealMaxWin: RPC returned error code %d: %s", resp.BaseResp.Code, resp.BaseResp.Message)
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
func (l *PrizeExplosionLogic) calculatePrizeAmount(realMaxWin, minAmount, maxAmount float64) float64 {
	if realMaxWin > maxAmount {
		// 真实数据超过配置最大值，直接使用真实数据
		return roundFloat(realMaxWin, 2)
	} else if realMaxWin > 0 {
		// 真实数据在配置区间内，随机生成 (真实数据+0.01, 最大值] 之间的值
		rangeMin := realMaxWin + 0.01
		rangeMax := maxAmount
		if rangeMin >= rangeMax {
			return roundFloat(maxAmount, 2)
		}
		return roundFloat(rangeMin+rand.Float64()*(rangeMax-rangeMin), 2)
	} else {
		// 无真实数据，在配置区间内随机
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

// maskAccount 账号脱敏处理（显示前3后2，中间用*代替）
func maskAccount(account string) string {
	if account == "" {
		return ""
	}
	
	// 将字符串转为rune数组以正确处理中文等多字节字符
	runes := []rune(account)
	length := len(runes)
	
	// 如果账号长度<=5，至少保留前后各1个字符
	if length <= 5 {
		if length <= 2 {
			return account // 太短，不脱敏
		}
		// 显示第一个和最后一个，中间用*代替
		return string(runes[0]) + strings.Repeat("*", length-2) + string(runes[length-1])
	}
	
	// 账号长度>5，显示前3后2，中间用*代替
	return string(runes[:3]) + strings.Repeat("*", length-5) + string(runes[length-2:])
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

	logx.WithContext(ctx).Infof("[PrizeExplosionGen] Redis cache updated, kept top %d records", displayLimit)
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
	logger.Info("[PrizeExplosionCleanup] === Cleanup activity started ===")

	// 计算1小时前的时间点（毫秒时间戳）
	oneHourAgo := time.Now().Add(-1 * time.Hour)
	beforeTimeMs := oneHourAgo.UnixMilli()
	beforeTime := fmt.Sprintf("%d", beforeTimeMs)

	logger.Infof("[PrizeExplosionCleanup] Target time: %s (ms), which is %s", beforeTime, oneHourAgo.Format("2006-01-02 15:04:05"))

	// 调用Games RPC清理日志
	cleanResp, err := l.svcCtx.RpcCli.GamesRpcClient().CleanExplosionLogs(ctx, &games.CleanExplosionLogsRequest{
		BeforeTime: beforeTime,
	})

	if err != nil {
		logger.Errorf("[PrizeExplosionCleanup] RPC call failed: %v", err)
		return err
	}

	if cleanResp.BaseResp.Code != svcErr.Success {
		logger.Errorf("[PrizeExplosionCleanup] Cleanup failed: %s", cleanResp.BaseResp.Message)
		return fmt.Errorf("cleanup failed: %s", cleanResp.BaseResp.Message)
	}

	logger.Infof("[PrizeExplosionCleanup] ✓ Cleanup completed, deleted %d records", cleanResp.DeletedCount)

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
						Every: 3 * time.Second, // 每3秒执行一次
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

	// 使用 Interval 支持秒级调度（每3秒）
	options := client.ScheduleOptions{
		ID: scheduleID,
		Spec: client.ScheduleSpec{
			Intervals: []client.ScheduleIntervalSpec{
				{
					Every: 3 * time.Second, // 每3秒执行一次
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

	logx.Infof("PrizeExplosionGenerationTask schedule created successfully: %s", handle.GetID())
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
