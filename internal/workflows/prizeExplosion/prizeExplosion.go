package prizeExplosion

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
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
func (l *PrizeExplosionLogic) PrizeExplosionGenerationActivity(ctx context.Context) error {
	logger := logx.WithContext(ctx)
	logger.Info("[PrizeExplosionGen] === Generation activity started ===")

	startTime := time.Now()

	// 1. 查询所有启用的爆奖配置（CompanyId=0表示查询所有公司）
	isEnabled := int32(1) // 只查询已启用的配置
	configListResp, err := l.svcCtx.RpcCli.GamesRpcClient().GetPrizeExplosionConfigList(ctx, &games.GetPrizeExplosionConfigListRequest{
		Pagination: &games.Pagination{
			Page:     1,
			PageSize: 1000,
		},
		CompanyId: 0,         // 0 = 查询所有公司
		IsEnabled: &isEnabled, // 只查询已启用的配置
	})

	if err != nil {
		logger.Errorf("[PrizeExplosionGen] Failed to get config list: %v", err)
		return err
	}

	if configListResp.BaseResp.Code != svcErr.Success {
		logger.Errorf("[PrizeExplosionGen] Get config list failed: %s", configListResp.BaseResp.Message)
		return fmt.Errorf("get config list failed: %s", configListResp.BaseResp.Message)
	}

	// 检查响应数据
	if configListResp == nil || configListResp.List == nil {
		logger.Info("[PrizeExplosionGen] No configs returned, skip generation")
		return nil
	}

	// 筛选出至少有一个端启用的配置（RPC已过滤 is_enabled=1）
	enabledConfigs := make([]*games.PrizeExplosionConfigData, 0)
	for _, config := range configListResp.List {
		if config == nil {
			continue // 跳过nil元素
		}
		// 至少一个端启用（H5/APP 或 PC）
		if config.H5AppEnabled == 1 || config.PcEnabled == 1 {
			enabledConfigs = append(enabledConfigs, config)
		}
	}

	if len(enabledConfigs) == 0 {
		logger.Info("[PrizeExplosionGen] No configs with enabled platforms found, skip generation")
		return nil
	}

	logger.Infof("[PrizeExplosionGen] Found %d configs with enabled platforms", len(enabledConfigs))

	// 2. 遍历每个配置，判断是否需要生成
	generatedCount := 0
	skippedCount := 0
	failedCount := 0

	for _, config := range enabledConfigs {
		if config == nil {
			continue // 跳过nil元素
		}

		// 2.1 判断是否到达生成时间
		shouldGenerate, err := l.shouldGenerateNow(ctx, config)
		if err != nil {
			logger.Errorf("[PrizeExplosionGen] Failed to check generation time for company %d: %v", config.CompanyId, err)
			failedCount++
			continue
		}

		if !shouldGenerate {
			skippedCount++
			continue
		}

		// 2.2 尝试获取分布式锁
		lockKey := fmt.Sprintf("explosion:lock:company_%d", config.CompanyId)
		lockValue := fmt.Sprintf("cronjob_%d", time.Now().UnixNano())
		locked, err := l.acquireLock(ctx, lockKey, lockValue, 30)
		if err != nil {
			logger.Errorf("[PrizeExplosionGen] Failed to acquire lock for company %d: %v", config.CompanyId, err)
			failedCount++
			continue
		}

		if !locked {
			logger.Infof("[PrizeExplosionGen] Failed to acquire lock for company %d, skip (another instance is generating)", config.CompanyId)
			skippedCount++
			continue
		}

		// 使用匿名函数确保锁立即释放（避免defer在for循环内累积）
		func() {
			defer l.releaseLock(ctx, lockKey, lockValue)

			// 2.3 执行生成逻辑
			if err := l.generateSingleLog(ctx, config); err != nil {
				logger.Errorf("[PrizeExplosionGen] ✗ Failed to generate for company %d: %v", config.CompanyId, err)
				failedCount++
				return
			}

			// 2.4 更新Redis中的上次生成时间
			if err := l.updateLastGenerationTime(ctx, config.CompanyId); err != nil {
				logger.Errorf("[PrizeExplosionGen] Failed to update last generation time for company %d: %v", config.CompanyId, err)
			}

			generatedCount++
		}()
	}

	duration := time.Since(startTime)
	logger.Infof("[PrizeExplosionGen] === Task completed: generated=%d, skipped=%d, failed=%d, duration=%v ===",
		generatedCount, skippedCount, failedCount, duration)

	return nil
}

// shouldGenerateNow 判断是否应该生成（根据上次生成时间和配置的间隔）
func (l *PrizeExplosionLogic) shouldGenerateNow(ctx context.Context, config *games.PrizeExplosionConfigData) (bool, error) {
	lastGenTimeKey := fmt.Sprintf("explosion:last_gen_time:%d", config.CompanyId)

	// 从Redis获取上次生成时间（Unix时间戳）
	lastGenTimeStr, err := l.svcCtx.Redis.Get(lastGenTimeKey)
	if err != nil && err.Error() != "redis: nil" {
		// Redis错误（非key不存在）
		return false, fmt.Errorf("failed to get last generation time from redis: %v", err)
	}

	if lastGenTimeStr == "" {
		// 第一次生成，应该生成
		return true, nil
	}

	// 解析上次生成时间
	var lastGenTime int64
	if _, err := fmt.Sscanf(lastGenTimeStr, "%d", &lastGenTime); err != nil {
		// 解析失败，认为应该生成
		return true, nil
	}

	// 计算时间差
	timeDiff := time.Now().Unix() - lastGenTime

	// 判断是否达到最小生成间隔
	shouldGenerate := timeDiff >= int64(config.GenerationIntervalMin)

	return shouldGenerate, nil
}

// acquireLock 获取Redis分布式锁
func (l *PrizeExplosionLogic) acquireLock(ctx context.Context, key, value string, expireSeconds int) (bool, error) {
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

// updateLastGenerationTime 更新上次生成时间到Redis
func (l *PrizeExplosionLogic) updateLastGenerationTime(ctx context.Context, companyID int64) error {
	key := fmt.Sprintf("explosion:last_gen_time:%d", companyID)
	value := fmt.Sprintf("%d", time.Now().Unix())

	// 设置永不过期（过期时间为0）
	err := l.svcCtx.Redis.Set(key, value)
	if err != nil {
		return fmt.Errorf("failed to update last generation time: %v", err)
	}

	return nil
}

// updateRedisCache 更新Redis缓存（最新10条数据）
func (l *PrizeExplosionLogic) updateRedisCache(ctx context.Context, companyID int64, logData *games.PrizeExplosionLogData) error {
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

	// 只保留最新10条
	err = l.svcCtx.Redis.Ltrim(cacheKey, 0, 9)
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

// generateSingleLog 为单个配置生成一条爆奖日志
func (l *PrizeExplosionLogic) generateSingleLog(ctx context.Context, config *games.PrizeExplosionConfigData) error {
	logger := logx.WithContext(ctx)

	// 检查config
	if config == nil {
		return fmt.Errorf("config is nil")
	}

	// 1. 随机选择币种
	if len(config.CurrencyTypes) == 0 {
		return fmt.Errorf("no currency types configured for company %d", config.CompanyId)
	}
	randomCurrency := config.CurrencyTypes[rand.Intn(len(config.CurrencyTypes))]

	// 2. 随机选择游戏（避免与上次重复）
	if len(config.GameTypes) == 0 {
		return fmt.Errorf("no game types configured for company %d", config.CompanyId)
	}

	selectedGame, err := l.selectRandomGame(ctx, config)
	if err != nil {
		return fmt.Errorf("failed to select game: %v", err)
	}

	// 3. 根据 categoryKey 和 gameTypeKey 查询游戏完整信息
	gameInfo, err := l.queryGameInfo(ctx, config.CompanyId, selectedGame)
	if err != nil {
		logger.Errorf("[PrizeExplosionGen] Failed to query game info: %v, use defaults", err)
	}

	// 使用查询到的信息或默认值
	gameCategory := gameInfo.GameCategoryName
	if gameCategory == "" {
		gameCategory = l.getGameCategoryName(selectedGame.CategoryKey)
	}
	productName := gameInfo.GameTypeName
	if productName == "" {
		productName = fmt.Sprintf("游戏-%s", selectedGame.GameTypeKey)
	}
	gameIcon := gameInfo.GameIcon

	// 4. 查询真实最大输赢（调用Reports RPC）
	realMaxWin := 0.0
	realMaxWinResp, err := l.queryRealMaxWin(ctx, config.CompanyId, selectedGame, randomCurrency)
	if err != nil {
		logger.Errorf("[PrizeExplosionGen] Failed to query real max win: %v, use 0", err)
		realMaxWin = 0.0
	} else if realMaxWinResp != nil && realMaxWinResp.MaxWinAmount > 0 {
		realMaxWin = realMaxWinResp.MaxWinAmount
		logger.Infof("[PrizeExplosionGen] Real max win from Reports: %.2f", realMaxWin)
	}

	// 5. 计算派奖金额
	prizeAmount := l.calculatePrizeAmount(realMaxWin, config.PrizeAmountMin, config.PrizeAmountMax)

	// 6. 随机生成间隔
	generationInterval := l.randomInt32(config.GenerationIntervalMin, config.GenerationIntervalMax)

	// 7. 调用Games RPC保存日志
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
		Remark:             fmt.Sprintf("真实最大输赢: %.2f", realMaxWin),
	})

	if err != nil {
		logger.Errorf("[PrizeExplosionGen] Failed to save log: %v", err)
		return err
	}

	if saveResp.BaseResp.Code != svcErr.Success {
		logger.Errorf("[PrizeExplosionGen] Save log failed: %s", saveResp.BaseResp.Message)
		return fmt.Errorf("save log failed: %s", saveResp.BaseResp.Message)
	}

	// 检查saveResp和LogData
	if saveResp == nil || saveResp.LogData == nil {
		logger.Errorf("[PrizeExplosionGen] ✗ SaveResp or LogData is nil for company %d", config.CompanyId)
		return fmt.Errorf("invalid save response")
	}

	logID := saveResp.LogId

	// 8. 更新Redis缓存（提升查询性能）
	if err := l.updateRedisCache(ctx, config.CompanyId, saveResp.LogData); err != nil {
		logger.Errorf("[PrizeExplosionGen] Failed to update redis cache: %v", err)
		// 不影响主流程
	}

	// 9. 发送Kafka消息（用于WebSocket推送）
	if err := l.sendKafkaMessage(ctx, config.CompanyId, logID, saveResp.LogData); err != nil {
		logger.Errorf("[PrizeExplosionGen] Failed to send kafka message: %v", err)
		// 不影响主流程
	}

	logger.Infof("[PrizeExplosionGen] ✓ Generated log %d for company %d: %.2f %s @ %s",
		logID, config.CompanyId, prizeAmount, randomCurrency, productName)

	return nil
}

// selectRandomGame 随机选择游戏（避免与上次重复）
func (l *PrizeExplosionLogic) selectRandomGame(ctx context.Context, config *games.PrizeExplosionConfigData) (*games.GameTypeConfigMessage, error) {
	logger := logx.WithContext(ctx)

	gameTypes := config.GameTypes
	if len(gameTypes) == 0 {
		return nil, fmt.Errorf("no game types available")
	}

	// 查询上一条日志，避免重复
	lastLogResp, err := l.svcCtx.RpcCli.GamesRpcClient().GetPrizeExplosionList(ctx, &games.GetPrizeExplosionListRequest{
		CompanyId: config.CompanyId,
	})

	var lastGameTypeKey string
	if err == nil && lastLogResp.BaseResp.Code == svcErr.Success && len(lastLogResp.List) > 0 {
		if lastLogResp.List[0] != nil {
			lastGameTypeKey = lastLogResp.List[0].GameTypeKey
		}
	}

	// 如果只有一个游戏，直接返回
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

		if selectedGame.GameTypeKey != lastGameTypeKey {
			logger.Infof("[PrizeExplosionGen] Selected game: %s (attempt %d)", selectedGame.GameTypeKey, i+1)
			return selectedGame, nil
		}
	}

	// 如果10次都重复，检查selectedGame
	if selectedGame == nil {
		return nil, fmt.Errorf("no valid game found after %d attempts", maxAttempts)
	}

	// 如果10次都重复，使用最后一次随机的
	logger.Infof("[PrizeExplosionGen] ⚠ Could not avoid duplicate game after %d attempts, using: %s", maxAttempts, selectedGame.GameTypeKey)
	return selectedGame, nil
}

// queryGameInfo 查询游戏信息（调用Games RPC）
func (l *PrizeExplosionLogic) queryGameInfo(ctx context.Context, companyID int64, selectedGame *games.GameTypeConfigMessage) (*GameInfoResult, error) {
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
		return nil, fmt.Errorf("RPC call failed: %v", err)
	}

	if resp.BaseResp != nil && resp.BaseResp.Code != 0 {
		return nil, fmt.Errorf("RPC returned error code %d: %s", resp.BaseResp.Code, resp.BaseResp.Message)
	}

	// 提取游戏信息
	result := &GameInfoResult{}

	if len(resp.List) > 0 {
		gameManage := resp.List[0]
		// 检查nil
		if gameManage == nil {
			return result, nil
		}

		result.GameCategoryName = gameManage.GameCategoryName
		result.GameTypeName = gameManage.GameTypeName

		// 优先使用多语言缩略图（中文），否则使用默认缩略图
		if gameManage.MultiThumb != nil {
			if zhThumb, ok := gameManage.MultiThumb["zh"]; ok && zhThumb != "" {
				result.GameIcon = zhThumb
			} else if len(gameManage.MultiThumb) > 0 {
				// 使用第一个可用的缩略图
				for _, thumb := range gameManage.MultiThumb {
					if thumb != "" {
						result.GameIcon = thumb
						break
					}
				}
			}
		}

		// 如果多语言图没有，使用默认thumb
		if result.GameIcon == "" && gameManage.Thumb != "" {
			result.GameIcon = gameManage.Thumb
		}
	}

	return result, nil
}

// queryRealMaxWin 查询真实最大输赢数据（调用Reports RPC）
func (l *PrizeExplosionLogic) queryRealMaxWin(ctx context.Context, companyID int64, selectedGame *games.GameTypeConfigMessage, currency string) (*reports.GetMaxWinByCompanyResponse, error) {
	// 调用Reports RPC
	resp, err := l.svcCtx.RpcCli.ReportRpcClient().GetMaxWinByCompany(ctx, &reports.GetMaxWinByCompanyRequest{
		CompanyId:      companyID,
		Currency:       currency,
		CategoryKey:    selectedGame.CategoryKey,
		GameTypeKey:    selectedGame.GameTypeKey,
		TimeRangeHours: 24, // 查询最近24小时
	})

	if err != nil {
		return nil, fmt.Errorf("RPC call failed: %v", err)
	}

	if resp.BaseResp != nil && resp.BaseResp.Code != 0 {
		return nil, fmt.Errorf("RPC returned error code %d: %s", resp.BaseResp.Code, resp.BaseResp.Message)
	}

	return resp, nil
}

// getGameCategoryName 根据 categoryKey 获取游戏分类名称
func (l *PrizeExplosionLogic) getGameCategoryName(categoryKey string) string {
	// TODO: 从配置或RPC查询游戏分类名称
	// 临时映射
	categoryMap := map[string]string{
		"lottery": "彩票",
		"slot":    "电子游戏",
		"live":    "真人",
		"sport":   "体育",
		"fish":    "捕鱼",
		"chess":   "棋牌",
	}

	if name, ok := categoryMap[categoryKey]; ok {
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

// sendKafkaMessage 发送Kafka消息（用于WebSocket推送）
func (l *PrizeExplosionLogic) sendKafkaMessage(ctx context.Context, companyID, logID int64, logData *games.PrizeExplosionLogData) error {
	logger := logx.WithContext(ctx)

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
			"product_name": logData.ProductName,
			"game_icon":    logData.GameIcon,
			"prize_amount": logData.PrizeAmount,
			"created_at":   logData.CreatedAt,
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
	beforeTime := fmt.Sprintf("%d", oneHourAgo.UnixMilli())

	logger.Infof("[PrizeExplosionCleanup] Target time: %s (ms)", beforeTime)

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
	
	// 尝试更新已存在的 schedule
	updateOptions := client.ScheduleUpdateOptions{
		DoUpdate: func(input client.ScheduleUpdateInput) (*client.ScheduleUpdate, error) {
			input.Description.Schedule.Spec = &client.ScheduleSpec{
				CronExpressions: []string{l.svcCtx.Config.CronjobInterval.PrizeExplosionGenerationInterval},
			}
			return &client.ScheduleUpdate{
				Schedule: &input.Description.Schedule,
			}, nil
		},
	}
	
	err := handle.Update(l.ctx, updateOptions)
	if err == nil {
		// 更新成功，说明 schedule 已存在
		logx.Infof("PrizeExplosionGenerationTask schedule already exists, updated successfully with cron: %s", l.svcCtx.Config.CronjobInterval.PrizeExplosionGenerationInterval)
		return nil
	}
	
	// 更新失败，说明 schedule 不存在，创建新的
	logx.Infof("Schedule does not exist, creating new one...")
	
	options := client.ScheduleOptions{
		ID: scheduleID,
		Spec: client.ScheduleSpec{
			CronExpressions: []string{l.svcCtx.Config.CronjobInterval.PrizeExplosionGenerationInterval},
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
			
			logx.Infof("PrizeExplosionGenerationTask schedule updated (after create conflict) with cron: %s", l.svcCtx.Config.CronjobInterval.PrizeExplosionGenerationInterval)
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
		logx.Infof("PrizeExplosionGenerationTask started with schedule: %s", ctx.Config.CronjobInterval.PrizeExplosionGenerationInterval)
	}

	// 启动爆奖清理任务
	if err := logic.StartPrizeExplosionCleanupTask(); err != nil {
		logx.Errorf("Failed to start PrizeExplosionCleanupTask: %v", err)
	} else {
		logx.Infof("PrizeExplosionCleanupTask started with schedule: %s", ctx.Config.CronjobInterval.PrizeExplosionCleanupInterval)
	}

	logx.Info("All PrizeExplosion Temporal tasks initialization completed")
}
