# 数据源使用快速指南

## 🚀 快速开始

### 1. 安装依赖

```bash
# 安装项目依赖
pip install -r requirements.txt

# 确保安装了数据源依赖
pip install akshare baostock
```

### 2. 基本使用

#### 创建数据采集器

```python
from src.ingestion.fetch_akshare import AStockDataFetcher

# 使用 AKShare（默认）
fetcher = AStockDataFetcher(
    start_date="2024-01-01",
    end_date="2024-01-31",
    data_source="akshare"
)

# 使用 baostock（推荐）
fetcher = AStockDataFetcher(
    start_date="2024-01-01",
    end_date="2024-01-31",
    data_source="baostock"
)

# 智能回退模式：优先使用 baostock，失败时自动切换到 AKShare
fetcher = AStockDataFetcher(
    start_date="2024-01-01",
    end_date="2024-01-31",
    data_source="baostock"  # 如果连接失败会自动使用 AKShare
)
```

### 3. 获取数据

#### 获取股票列表
```python
# 获取所有 A 股股票列表
stock_list = fetcher.fetch_stock_list()
print(f"共获取 {len(stock_list)} 只股票")
print(stock_list.head())
```

#### 获取单只股票日线数据
```python
# 获取平安银行（000001）的日线数据
daily_data = fetcher.fetch_daily_price("000001", adjust="hfq")  # 后复权
print(f"获取 {len(daily_data)} 条日线数据")
print(daily_data.head())
```

#### 批量获取多只股票数据
```python
# 批量获取多只股票数据
codes = ["000001", "000002", "600000", "600036"]
batch_data = fetcher.fetch_batch_daily_prices(
    codes, 
    adjust="hfq", 
    max_workers=5  # 并发数
)
print(f"批量获取 {len(batch_data)} 条数据")
```

#### 获取财务数据
```python
# 获取财务指标和财务摘要
fin_indicators, fin_abstract = fetcher.fetch_financial_data("000001")
print(f"财务指标: {len(fin_indicators)} 条")
print(f"财务摘要: {len(fin_abstract)} 条")
```

#### 获取其他数据
```python
# 获取行业分类
industry_data = fetcher.fetch_industry_data()
print(f"行业数据: {len(industry_data)} 个行业")

# 获取指数数据
index_data = fetcher.fetch_index_daily("000300")  # 沪深300
print(f"指数数据: {len(index_data)} 条")

# 获取基金持仓
fund_data = fetcher.fetch_fund_holding("2023年三季度")
print(f"基金持仓: {len(fund_data)} 条")
```

### 4. 使用 Pipeline

#### 每日数据采集
```python
from src.ingestion.pipeline import run_daily_ingestion

# 使用 AKShare 采集
stats = run_daily_ingestion(
    trade_date="2024-01-15",
    max_workers=5,
    stock_limit=100,  # 限制采集前100只股票用于测试
    data_source="akshare"
)
print(f"采集统计: {stats}")

# 使用 baostock 采集（推荐）
stats = run_daily_ingestion(
    trade_date="2024-01-15",
    max_workers=5,
    stock_limit=100,
    data_source="baostock"
)
print(f"采集统计: {stats}")
```

### 5. 数据源对比

| 特性 | AKShare | baostock |
|------|---------|----------|
| **稳定性** | ⭐⭐⭐ | ⭐⭐⭐⭐⭐ |
| **功能丰富度** | ⭐⭐⭐⭐⭐ | ⭐⭐⭐⭐ |
| **复权支持** | ⭐⭐⭐⭐ | ⭐⭐⭐⭐⭐ |
| **访问限制** | 可能有 API 限流 | 相对稳定 |
| **推荐用途** | 备用数据源 | 主要数据源 |

### 6. 最佳实践

#### 生产环境配置
```python
# 生产环境推荐配置
fetcher = AStockDataFetcher(
    start_date="2024-01-01",
    end_date="2024-01-31",
    data_source="baostock"  # 主要数据源
)

# 批量采集配置
codes = get_all_stock_codes()  # 获取所有股票代码
batch_data = fetcher.fetch_batch_daily_prices(
    codes,
    adjust="hfq",
    max_workers=8  # 根据服务器性能调整
)
```

#### 错误处理
```python
try:
    fetcher = AStockDataFetcher(
        start_date="2024-01-01",
        end_date="2024-01-31",
        data_source="baostock"
    )
    
    # 采集数据
    daily_data = fetcher.fetch_daily_price("000001")
    
    if daily_data.empty:
        print("数据获取失败或为空")
    else:
        print(f"成功获取 {len(daily_data)} 条数据")
        
except Exception as e:
    print(f"数据采集失败: {e}")
finally:
    fetcher.close()  # 确保关闭连接
```

#### 性能优化
```python
# 1. 合理设置并发数
max_workers = 5  # 建议 3-10

# 2. 分批处理大量股票
all_codes = get_all_stock_codes()
batch_size = 100

for i in range(0, len(all_codes), batch_size):
    batch_codes = all_codes[i:i+batch_size]
    batch_data = fetcher.fetch_batch_daily_prices(
        batch_codes, 
        max_workers=max_workers
    )
    # 处理 batch_data
```

### 7. 常见问题

#### Q: AKShare 连接失败怎么办？
A: 系统会自动回退到 AKShare，或者手动设置 `data_source="akshare"`

#### Q: 如何提高采集速度？
A: 
- 增加 `max_workers` 参数
- 使用 baostock 作为主要数据源
- 分批处理大量股票

#### Q: 数据复权如何选择？
A: 
- `adjust="hfq"`：后复权，适合长期分析
- `adjust="qfq"`：前复权，适合短期分析
- `adjust="no"`：不复权

#### Q: 如何处理网络异常？
A: 
- 添加重试机制
- 使用 try-catch 包装
- 监控连接状态

### 8. 测试验证

运行测试脚本验证功能：
```bash
# 运行简化测试
python simple_test.py

# 运行完整测试（需要配置文件）
python test_data_source.py
```

### 9. 监控和日志

系统会自动记录数据源使用情况：
```
INFO: [baostock] 登录成功
INFO: [baostock] 000001 获取 5 条记录
INFO: [ODS] 保存 5 行 -> data/ods/daily_price/dt=2024-01-15/part-00000.parquet
```

### 10. 故障排除

如果遇到问题，请检查：

1. **网络连接**：确保能访问数据源服务器
2. **依赖安装**：确认 akshare 和 baostock 已正确安装
3. **API 限流**：如果遇到限流，降低采集频率或使用 baostock
4. **日期格式**：确保日期格式正确（YYYY-MM-DD）

---

**提示**：推荐在生产环境中主要使用 baostock 数据源，AKShare 作为备用数据源。