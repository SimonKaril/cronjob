# 游戏信息查询集成

## ✅ 实现完成

游戏信息查询功能已成功实现，现在可以根据`categoryKey`和`gameTypeKey`自动查询游戏的完整信息。

---

## 📋 实现内容

### 1. **数据结构定义**

```go
// GameInfoResult 游戏信息查询结果
type GameInfoResult struct {
    GameCategoryName string // 游戏分类名称
    GameTypeName     string // 游戏类型名称（产品名称）
    GameIcon         string // 游戏图标（缩略图）
}
```

---

### 2. **RPC调用实现**

#### `queryGameInfo` 方法

```go
func (l *PrizeExplosionLogic) queryGameInfo(
    ctx context.Context, 
    companyID int64, 
    selectedGame *games.GameTypeConfigMessage,
) (*GameInfoResult, error)
```

**调用接口：** `Games.GetGameManageList`

**请求参数：**
```go
&games.GetGameManageListRequest{
    CategoryKey: selectedGame.CategoryKey,  // 游戏大类key
    TypeKey:     selectedGame.GameTypeKey,  // 游戏子类key
    CompanyId:   companyID,                 // 公司ID
    Pagination: &games.Pagination{
        Page:     1,
        PageSize: 1,                        // 只需要第一条记录
    },
}
```

**返回数据提取：**
1. **游戏分类名称** (`GameCategoryName`)
   - 来源：`gameManage.GameCategoryName`
   - 示例：`"老虎机"`, `"真人娱乐场"`

2. **游戏类型名称** (`GameTypeName`)
   - 来源：`gameManage.GameTypeName`
   - 示例：`"PG电子"`, `"Evolution视讯"`
   - **用作产品名称显示**

3. **游戏图标** (`GameIcon`)
   - 优先级1：多语言缩略图（中文）`gameManage.MultiThumb["zh"]`
   - 优先级2：第一个可用的多语言缩略图
   - 优先级3：默认缩略图 `gameManage.Thumb`

---

### 3. **集成到生成逻辑**

#### 修改位置：`generateSingleLog` 方法

**Before (使用占位符)：**
```go
// 3. 根据 categoryKey 和 gameTypeKey 查询游戏完整信息
// TODO: 调用Games RPC获取游戏名称、图标等信息
// 临时使用占位符
gameCategory := l.getGameCategoryName(selectedGame.CategoryKey)
productName := fmt.Sprintf("游戏-%s", selectedGame.GameTypeKey)
gameIcon := ""
```

**After (调用RPC查询)：**
```go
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
```

---

## 🔄 执行流程

```
定时任务执行
    ↓
遍历爆奖配置
    ↓
随机选择游戏（categoryKey + gameTypeKey）
    ↓
【调用Games RPC】
    → GetGameManageList
    → 根据categoryKey、gameTypeKey、companyId查询
    → 返回游戏管理信息
    ↓
【提取游戏信息】
    ├─ GameCategoryName（游戏分类名称）
    ├─ GameTypeName（产品名称）
    └─ GameIcon（缩略图URL）
    ↓
【降级处理】
    IF RPC失败或无数据:
        使用默认值/占位符
    ↓
保存到爆奖日志
    ↓
完成
```

---

## 📊 数据示例

### 示例1：PG老虎机

**输入：**
- `categoryKey`: `"slot"`
- `gameTypeKey`: `"pg_slot"`
- `companyId`: `1`

**查询结果：**
```go
GameInfoResult{
    GameCategoryName: "老虎机",
    GameTypeName:     "PG电子",
    GameIcon:         "https://cdn.example.com/games/pg_slot.png",
}
```

**保存到日志：**
```
游戏分类: 老虎机
产品名称: PG电子
游戏图标: https://cdn.example.com/games/pg_slot.png
```

---

### 示例2：Evolution真人

**输入：**
- `categoryKey`: `"live_casino"`
- `gameTypeKey`: `"evo_baccarat"`
- `companyId`: `1`

**查询结果：**
```go
GameInfoResult{
    GameCategoryName: "真人娱乐场",
    GameTypeName:     "Evolution百家乐",
    GameIcon:         "https://cdn.example.com/games/evo_baccarat.png",
}
```

---

## 🛡️ 容错机制

### 1. **RPC调用失败**
```go
gameInfo, err := l.queryGameInfo(ctx, config.CompanyId, selectedGame)
if err != nil {
    logger.Errorf("[PrizeExplosionGen] Failed to query game info: %v, use defaults", err)
    // 继续使用默认值，不影响主流程
}
```

### 2. **游戏分类名称缺失**
```go
gameCategory := gameInfo.GameCategoryName
if gameCategory == "" {
    gameCategory = l.getGameCategoryName(selectedGame.CategoryKey)  // 使用内置映射
}
```

### 3. **产品名称缺失**
```go
productName := gameInfo.GameTypeName
if productName == "" {
    productName = fmt.Sprintf("游戏-%s", selectedGame.GameTypeKey)  // 使用占位符
}
```

### 4. **游戏图标缺失**
```go
gameIcon := gameInfo.GameIcon
// gameIcon可以为空，前端使用默认图标
```

---

## 📝 日志输出示例

### 成功查询
```
[PrizeExplosionGen] Query game info for slot/pg_slot
[PrizeExplosionGen] Game info: category="老虎机", product="PG电子", icon="https://..."
[PrizeExplosionGen] ✓ Generated log with complete game info
```

### 查询失败（降级）
```
[PrizeExplosionGen] Failed to query game info: RPC timeout, use defaults
[PrizeExplosionGen] Using fallback: category="老虎机", product="游戏-pg_slot", icon=""
```

### 部分数据缺失
```
[PrizeExplosionGen] Game info incomplete, using defaults
[PrizeExplosionGen] Category: "老虎机" (from mapping), Product: "PG电子" (from RPC), Icon: "" (empty)
```

---

## 🎯 功能特点

### 1. **真实数据显示**
- 显示真实的游戏类型名称
- 显示正确的游戏分类
- 显示游戏缩略图

### 2. **多语言支持**
- 优先使用中文缩略图
- 支持回退到其他语言
- 支持默认缩略图

### 3. **高可用性**
- RPC失败不影响主流程
- 数据缺失自动降级
- 保证日志一定能生成

### 4. **性能优化**
- 只查询第一条记录
- 查询结果直接使用
- 避免不必要的数据传输

---

## 🔍 字段映射关系

| 源字段 (Games RPC) | 目标字段 (爆奖日志) | 说明 |
|-------------------|-------------------|------|
| `gameManage.GameCategoryName` | `game_category` | 游戏分类名称 |
| `gameManage.GameTypeName` | `product_name` | 产品名称 |
| `gameManage.MultiThumb["zh"]` | `game_icon` | 游戏图标（优先中文） |
| `gameManage.Thumb` | `game_icon` | 游戏图标（回退） |

---

## ✅ 编译验证

```bash
cd c:\project\cronjob
go build  # ✅ 成功
```

---

## 🧪 测试建议

### 1. 单元测试
```go
func TestQueryGameInfo(t *testing.T) {
    // Mock Games RPC
    // 测试：成功查询、RPC失败、数据缺失等场景
}
```

### 2. 集成测试
- 启动Games服务
- 启动Cronjob服务
- 创建爆奖配置
- 观察日志中的游戏信息
- 验证数据库中保存的游戏信息

### 3. 数据验证
```sql
-- 查询生成的爆奖日志
SELECT 
    id,
    game_category,
    product_name,
    game_icon,
    category_key,
    game_type_key
FROM prize_explosion_log
ORDER BY created_at DESC
LIMIT 10;
```

**期望结果：**
- `game_category` 不为空
- `product_name` 是真实的游戏名称（不是占位符）
- `game_icon` 是有效的URL或为空

---

## 📋 数据库字段

爆奖日志表 `prize_explosion_log` 中相关字段：

```sql
CREATE TABLE `prize_explosion_log` (
    `id` bigint unsigned NOT NULL AUTO_INCREMENT,
    `game_category` varchar(100) NOT NULL COMMENT '游戏分类名称',
    `category_key` varchar(50) NOT NULL COMMENT '游戏大类key',
    `game_type_key` varchar(50) NOT NULL COMMENT '游戏子类key',
    `product_name` varchar(100) NOT NULL COMMENT '产品名称',
    `game_icon` varchar(500) DEFAULT NULL COMMENT '游戏图标',
    ...
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
```

---

## 🎨 前端展示效果

### Before（使用占位符）
```
游戏分类: 电子游戏
产品名称: 游戏-pg_slot
游戏图标: [无]
```

### After（使用真实数据）
```
游戏分类: 老虎机
产品名称: PG电子
游戏图标: [显示游戏Logo]
```

---

## ✅ 完成状态

- ✅ 定义GameInfoResult结构体
- ✅ 实现queryGameInfo方法
- ✅ 调用Games.GetGameManageList RPC
- ✅ 集成到generateSingleLog逻辑
- ✅ 实现容错降级机制
- ✅ 处理多语言缩略图
- ✅ 编译验证通过

---

**游戏信息查询功能完成！** 🎉

现在爆奖日志可以显示真实的游戏名称和图标了。
