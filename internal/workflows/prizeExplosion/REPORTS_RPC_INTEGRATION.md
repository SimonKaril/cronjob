# Reports RPC集成 - 获取最大输赢数据

## ✅ 实现完成

Reports RPC接口 `GetMaxWinByCompany` 已成功实现并集成到爆奖功能中。

---

## 📋 实现内容

### 1. **Reports服务端**

#### Proto定义 (`reports/reports.proto`)

```protobuf
// 获取最大输赢请求
message GetMaxWinByCompanyRequest {
  int64 companyId = 1;          // 公司ID（必填）
  string currency = 2;          // 币种（必填，如：CNY、USD）
  string categoryKey = 3;       // 游戏大类key（可选，如：slot、live_casino）
  string gameTypeKey = 4;       // 游戏子类key（可选，如：pg_slot、evo_baccarat）
  int64 startTimeStamp = 5;     // 开始时间戳（可选）
  int64 endTimeStamp = 6;       // 结束时间戳（可选）
  int32 timeRangeHours = 7;     // 时间范围（小时，默认24小时）
}

// 获取最大输赢响应
message GetMaxWinByCompanyResponse {
  BaseResponse baseResp = 1;
  double maxWinAmount = 2;      // 最大输赢金额
  int64 userId = 3;             // 用户ID
  string account = 4;           // 用户账号
  string gameName = 5;          // 游戏名称
  int64 betTime = 6;            // 下注时间戳
  int32 recordCount = 7;        // 查询到的记录数
}

// RPC服务定义
service reports {
  // 获取公司指定游戏的最大输赢数据（用于爆奖日志生成）
  rpc GetMaxWinByCompany(GetMaxWinByCompanyRequest) returns (GetMaxWinByCompanyResponse);
}
```

#### Logic实现 (`reports/internal/logic/getMaxWinByCompanyLogic.go`)

**查询逻辑：**
1. 参数校验（companyId、currency必填）
2. 确定时间范围（默认最近24小时）
3. 查询`bet_detail_metadata`表
4. 筛选条件：
   - `company_id` - 公司ID
   - `currency` - 币种
   - `category_key` - 游戏大类（可选）
   - `game_type_key` - 游戏子类（可选）
   - `settled_time` - 结算时间范围
   - `bet_status` - 已结算状态 (2, 5, 31, 42, 44)
5. 使用MAX函数获取最大`profit_and_loss`
6. 返回最大值及详细信息

**SQL示例：**
```sql
SELECT 
    MAX(profit_and_loss) as max_win_amount,
    COUNT(*) as record_count
FROM bet_detail_metadata
WHERE company_id = ?
  AND currency = ?
  AND settled_time BETWEEN ? AND ?
  AND bet_status IN (2, 5, 31, 42, 44)
  AND category_key = ?        -- 可选
  AND game_type_key = ?       -- 可选
```

---

### 2. **Cronjob客户端**

#### RPC调用实现 (`cronjob/internal/workflows/prizeExplosion/prizeExplosion.go`)

```go
// queryRealMaxWin 查询真实最大输赢数据（调用Reports RPC）
func (l *PrizeExplosionLogic) queryRealMaxWin(
    ctx context.Context, 
    companyID int64, 
    selectedGame *games.GameTypeConfigMessage, 
    currency string,
) (*reports.GetMaxWinByCompanyResponse, error) {
    // 调用Reports RPC
    resp, err := l.svcCtx.RpcCli.ReportRpcClient().GetMaxWinByCompany(ctx, 
        &reports.GetMaxWinByCompanyRequest{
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
        return nil, fmt.Errorf("RPC error: %s", resp.BaseResp.Message)
    }

    return resp, nil
}
```

#### 集成到生成逻辑

```go
// 在generateSingleLog方法中调用
func (l *PrizeExplosionLogic) generateSingleLog(...) error {
    // ... 前面的逻辑 ...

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

    // 5. 计算派奖金额（基于真实数据）
    prizeAmount := l.calculatePrizeAmount(realMaxWin, config.PrizeAmountMin, config.PrizeAmountMax)
    
    // ... 后续逻辑 ...
}
```

---

## 🔄 数据流程

```
Cronjob定时任务（每10秒）
    ↓
查询启用的爆奖配置
    ↓
遍历每个配置
    ↓
【调用Reports RPC】
    → GetMaxWinByCompany
    → 查询指定公司/游戏/币种的最大输赢
    → 返回maxWinAmount
    ↓
【计算派奖金额】
    IF realMaxWin > 0:
        使用真实数据作为参考
    ELSE:
        使用配置的最小/最大值随机生成
    ↓
保存爆奖日志到MySQL
    ↓
发送Kafka消息
    ↓
完成
```

---

## 📊 查询参数说明

### 时间范围逻辑

1. **指定时间戳**
   - 如果提供了`startTimeStamp`和`endTimeStamp`，使用指定范围
   
2. **默认时间范围**
   - 如果未提供时间戳，使用`timeRangeHours`（默认24小时）
   - 查询范围：当前时间 - N小时 ~ 当前时间

3. **示例**
   ```go
   // 查询最近24小时
   TimeRangeHours: 24
   
   // 查询指定时间段
   StartTimeStamp: 1674000000
   EndTimeStamp:   1674086400
   ```

### 游戏筛选

1. **只指定大类**
   ```go
   CategoryKey: "slot"
   GameTypeKey: ""  // 查询所有slot游戏
   ```

2. **指定具体游戏**
   ```go
   CategoryKey: "slot"
   GameTypeKey: "pg_slot"  // 只查询PG老虎机
   ```

3. **不指定游戏**
   ```go
   CategoryKey: ""
   GameTypeKey: ""  // 查询所有游戏
   ```

---

## ✅ 编译验证

### Reports服务
```bash
cd c:\project\reports
go build  # ✅ 成功
```

### Cronjob服务
```bash
cd c:\project\cronjob
go build  # ✅ 成功
```

### Proto文件同步
```bash
# 已复制到 common 项目
c:\project\common\protocol\reports\reports.pb.go
c:\project\common\protocol\reports\reports_grpc.pb.go
```

---

## 🎯 功能特点

### 1. **真实数据驱动**
- 查询真实的注单数据
- 基于实际玩家输赢
- 数据更真实可信

### 2. **灵活筛选**
- 支持按公司筛选
- 支持按币种筛选
- 支持按游戏类型筛选
- 支持自定义时间范围

### 3. **容错处理**
- RPC调用失败时使用随机值
- 无数据时使用配置的最小/最大值
- 不影响主流程执行

### 4. **性能优化**
- 使用索引查询
- 只查询已结算注单
- 限制查询时间范围

---

## 📝 日志输出示例

### 成功查询
```
[PrizeExplosionGen] Real max win from Reports: 125678.50
[PrizeExplosionGen] Calculated prize amount: 100000.00 (based on real max win)
```

### 查询失败（降级）
```
[PrizeExplosionGen] Failed to query real max win: RPC timeout, use 0
[PrizeExplosionGen] Using random prize amount: 50000.00
```

### 无数据
```
[PrizeExplosionGen] Real max win from Reports: 0.00 (no records found)
[PrizeExplosionGen] Using random prize amount: 35000.00
```

---

## 🔍 测试建议

### 1. 单元测试
```go
// 测试Reports RPC调用
func TestQueryRealMaxWin(t *testing.T) {
    // Mock RPC client
    // 测试各种场景：成功、失败、无数据
}
```

### 2. 集成测试
- 启动Reports服务
- 启动Cronjob服务
- 创建爆奖配置（启用状态）
- 观察日志输出
- 验证是否调用Reports RPC

### 3. 性能测试
- 测试高并发查询
- 测试大数据量查询
- 验证响应时间

---

## ✅ 完成状态

- ✅ Proto定义完成
- ✅ Reports服务端实现
- ✅ Logic层实现
- ✅ Cronjob客户端集成
- ✅ RPC调用实现
- ✅ 编译验证通过
- ✅ Proto文件同步到common

---

**Reports RPC集成完成！** 🎉

现在爆奖功能可以基于真实的玩家输赢数据来生成爆奖日志了。
