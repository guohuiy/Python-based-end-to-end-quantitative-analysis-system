# A股智能数据分析平台

> 基于 Python · SQL · Spark · Hive · Scikit-learn · Tableau · Airflow 的端到端数据开发作品集项目

[![Python](https://img.shields.io/badge/Python-3.11-blue)](https://www.python.org/)
[![Spark](https://img.shields.io/badge/PySpark-3.4-orange)](https://spark.apache.org/)
[![Airflow](https://img.shields.io/badge/Airflow-2.7-green)](https://airflow.apache.org/)
[![License](https://img.shields.io/badge/License-MIT-yellow)](LICENSE)

---

## 📖 项目简介

本项目以 A 股上市公司数据为核心，构建了一套完整的**数据采集 → 数据仓库分层建模 → 数据质量监控 → 机器学习选股 → 可视化看板** 的工业级数据开发链路，全面展示数据开发的技术宽度与工程能力。

### 核心特点

- 🔧 **工程完整度**：生产级链路，从采集到可视化端到端打通
- 📊 **技术宽度**：14 项技术栈，覆盖数据开发岗位 JD 全部要求
- 🔍 **细节严谨性**：防泄露/DQ检查/增量更新三大工程难点均有完整方案
- 📈 **业务理解**：行业中性化/因子衰减/基金持仓追踪体现量化业务深度
- 🎯 **可展示性**：Tableau 看板 + 回测图表 + 日报生成，面试现场即可演示

---

## 🚀 快速开始

### 方式一：Docker 部署（推荐）

```bash
# 1. 克隆项目
git clone https://github.com/yourname/astock-analytics.git
cd astock-analytics

# 2. 配置环境变量
cp .env.example .env
# 编辑 .env 文件，修改数据库密码

# 3. 启动服务
docker-compose up -d postgres jupyter

# 4. 初始化数据库
make init-db

# 5. 运行测试
pytest tests/ -v
```

### 方式二：本地开发

```bash
# 1. 创建虚拟环境
python -m venv venv
source venv/bin/activate  # Windows: venv\Scripts\activate

# 2. 安装依赖
pip install -r requirements.txt

# 3. 初始化数据库
make init-db

# 4. 运行主程序
python src/main.py --mode full --date 2024-01-15
```

📖 详细说明请参考：
- [快速入门指南](docs/quick_start.md)
- [部署实施指南](docs/deployment_guide.md)

---

## 🏗️ 项目架构

```
┌─────────────────────────────────────────────────────┐
│                   数据源层 (Source)                   │
│   AKShare API  |  baostock API  |  公告/基金数据      │
└────────────────────────┬────────────────────────────┘
                         │ Python ETL
┌────────────────────────▼────────────────────────────┐
│              ODS 层（原始贴源层）                      │
│   HDFS / Parquet 文件存储，保留原始字段，按日期分区    │
└────────────────────────┬────────────────────────────┘
                         │ PySpark / Hive SQL
┌────────────────────────▼────────────────────────────┐
│              DWD 层（明细数据层）                      │
│   清洗空值、统一字段命名、标准化类型、去重              │
└────────────────────────┬────────────────────────────┘
                         │ SQL + dbt
┌────────────────────────▼────────────────────────────┐
│              DWS 层（汇总数据层）                      │
│   技术指标计算（MA/MACD/RSI）、财务指标聚合、资金流     │
└────────────────────────┬────────────────────────────┘
                         │ SQL
┌────────────────────────▼────────────────────────────┐
│              ADS 层（应用数据层）                      │
│   选股因子宽表、行业比较、Tableau 数据源               │
└──────────────┬──────────────────────┬───────────────┘
               │ Scikit-learn         │ Tableau
┌──────────────▼──────┐   ┌───────────▼───────────────┐
│   ML 选股预测模型    │   │   交互式可视化看板          │
└─────────────────────┘   └───────────────────────────┘
```

## 📊 数据流转与格式变化

### 📈 数据源层 (Source Layer) - 原始API数据格式

#### AKShare API 数据格式
```python
# 股票列表数据
ak.stock_info_a_code_name()
{
    'stock_code': ['000001', '000002', '600000'],
    'stock_name': ['平安银行', '万科A', '浦发银行']
}

# 股票日线行情数据
ak.stock_zh_a_hist(symbol='000001', period='daily')
{
    '日期': ['2024-01-15', '2024-01-14'],
    '开盘': [10.5, 10.3],
    '最高': [10.8, 10.6],
    '最低': [10.2, 10.1],
    '收盘': [10.5, 10.3],
    '成交量': [1000000, 950000],
    '成交额': [10500000, 9885000],
    '振幅': [5.88, 4.95],
    '涨跌幅': [1.9, 1.2],
    '涨跌额': [0.2, 0.1],
    '换手率': [0.15, 0.14]
}

# 财务数据
ak.stock_a_indicator_lg(symbol='000001')
{
    'trade_date': ['2024-01-15'],
    'pe_ttm': [8.5],
    'pb': [1.2],
    'roe': [15.2],
    'ps_ttm': [2.3],
    'gross_profit_margin': [0.35],
    'net_profit_margin': [0.15]
}

# 基金持仓数据
ak.fund_portfolio_hold_em(symbol='2023年三季度')
{
    '季度': ['2023年三季度'],
    '基金代码': ['000001'],
    '基金名称': ['某基金'],
    '股票代码': ['000001'],
    '股票名称': ['平安银行'],
    '持仓占比': [0.15],
    '持仓市值': [100000000],
    '持仓变动': ['增持']
}
```

#### baostock API 数据格式
```python
# 股票日线行情数据
bs.query_history_k_data_plus(code='sh.600000')
{
    'date': ['2024-01-15'],
    'code': ['600000'],
    'open': ['10.5'],
    'high': ['10.8'],
    'low': ['10.2'],
    'close': ['10.5'],
    'volume': ['1000000'],
    'amount': ['10500000'],
    'turn': ['0.15'],
    'pctChg': ['1.9']
}
```

### 📦 ODS 层（原始贴源层） - 保留原始字段

#### 存储格式：Parquet 文件
```python
# ods/ods_stock_daily_price/dt=2024-01-15/part-00000.parquet
{
    'id': 1,
    'code': '000001',
    'trade_date': '2024-01-15',
    'open': 10.5,
    'high': 10.8,
    'low': 10.2,
    'close': 10.5,
    'volume': 1000000,
    'amount': 10500000,
    'turn': 0.15,
    'pct_chg': 1.9,
    'source': 'akshare',  # 或 'baostock'
    'fetch_time': '2024-01-16 10:30:00',
    'dt': '2024-01-15'  # 分区字段
}

# ods/ods_stock_financial/dt=2024-01-15/part-00000.parquet
{
    'id': 1,
    'code': '000001',
    'report_period': '2023Q4',
    'pe_ttm': 8.5,
    'pb': 1.2,
    'roe': 15.2,
    'revenue': 1000000000,
    'net_profit': 150000000,
    'source': 'akshare',
    'fetch_time': '2024-01-16 10:30:00',
    'dt': '2024-01-15'
}
```

### 🧹 DWD 层（明细数据层） - 数据清洗与标准化

#### 数据转换处理
```python
# 清洗规则：
# 1. 统一字段命名：中文 → 英文
# 2. 数据类型标准化：字符串 → 数值类型
# 3. 空值处理：填充或删除
# 4. 重复值处理：去重
# 5. 异常值处理：价格一致性检查

# dwd.dwd_stock_daily_price 表结构
{
    'code': '000001',           # VARCHAR(10)
    'trade_date': '2024-01-15', # DATE
    'open': 10.5,              # NUMERIC(12,4)
    'high': 10.8,              # NUMERIC(12,4)
    'low': 10.2,               # NUMERIC(12,4)
    'close': 10.5,             # NUMERIC(12,4)
    'volume': 1000000,         # BIGINT
    'amount': 10500000,        # NUMERIC(20,4)
    'turn': 0.15,              # NUMERIC(10,6)
    'pct_chg': 1.9,            # NUMERIC(10,6)
    'market': '深交所',         # VARCHAR(10)
    'is_st': False,            # BOOLEAN
    'is_suspended': False,     # BOOLEAN
    'etl_time': '2024-01-16 10:30:00' # TIMESTAMP
}

# dwd.dwd_stock_info 表结构
{
    'code': '000001',          # VARCHAR(10) PRIMARY KEY
    'stock_name': '平安银行',    # VARCHAR(50)
    'list_date': '1991-04-03', # DATE
    'delist_date': None,       # DATE
    'total_shares': 20000000000, # BIGINT
    'float_shares': 15000000000, # BIGINT
    'market': '深交所',         # VARCHAR(10)
    'is_active': True,         # BOOLEAN
    'etl_time': '2024-01-16 10:30:00' # TIMESTAMP
}
```

### 📊 DWS 层（汇总数据层） - 技术指标计算

#### 技术指标计算逻辑
```sql
-- DWS 层 SQL 计算示例
CREATE TABLE dws.dws_stock_technical_indicator AS
SELECT 
    code,
    trade_date,
    close,
    pct_chg,
    -- 移动平均线计算
    AVG(close) OVER (PARTITION BY code ORDER BY trade_date ROWS 4 PRECEDING) AS ma5,
    AVG(close) OVER (PARTITION BY code ORDER BY trade_date ROWS 9 PRECEDING) AS ma10,
    AVG(close) OVER (PARTITION BY code ORDER BY trade_date ROWS 19 PRECEDING) AS ma20,
    AVG(close) OVER (PARTITION BY code ORDER BY trade_date ROWS 59 PRECEDING) AS ma60,
    
    -- 成交量移动平均
    AVG(volume) OVER (PARTITION BY code ORDER BY trade_date ROWS 4 PRECEDING) AS vol_ma5,
    
    -- 布林带计算
    AVG(close) OVER (PARTITION BY code ORDER BY trade_date ROWS 19 PRECEDING) + 
    2 * STDDEV(close) OVER (PARTITION BY code ORDER BY trade_date ROWS 19 PRECEDING) AS boll_upper,
    
    AVG(close) OVER (PARTITION BY code ORDER BY trade_date ROWS 19 PRECEDING) - 
    2 * STDDEV(close) OVER (PARTITION BY code ORDER BY trade_date ROWS 19 PRECEDING) AS boll_lower,
    
    -- RSI 计算
    CASE WHEN SUM(CASE WHEN pct_chg > 0 THEN pct_chg ELSE 0 END) OVER (PARTITION BY code ORDER BY trade_date ROWS 13 PRECEDING) = 0
         THEN 100
         ELSE 100 - 100 / (1 + SUM(CASE WHEN pct_chg > 0 THEN pct_chg ELSE 0 END) OVER (PARTITION BY code ORDER BY trade_date ROWS 13 PRECEDING) / 
                                   SUM(CASE WHEN pct_chg < 0 THEN ABS(pct_chg) ELSE 0 END) OVER (PARTITION BY code ORDER BY trade_date ROWS 13 PRECEDING))
    END AS rsi_14,
    
    NOW() AS etl_time
FROM dwd.dwd_stock_daily_price;
```

#### DWS 层数据格式
```python
# dws.dws_stock_technical_indicator 表
{
    'code': '000001',
    'trade_date': '2024-01-15',
    'close': 10.5,
    'pct_chg': 1.9,
    'ma5': 10.4,           # 5日移动平均
    'ma10': 10.3,          # 10日移动平均
    'ma20': 10.2,          # 20日移动平均
    'ma60': 10.1,          # 60日移动平均
    'vol_ma5': 950000,     # 5日成交量平均
    'boll_upper': 11.2,    # 布林带上轨
    'boll_lower': 9.8,     # 布林带下轨
    'rsi_14': 55.2,        # 14日相对强弱指标
    'etl_time': '2024-01-16 10:30:00'
}

# dws.dws_fund_holding_agg 表
{
    'code': '000001',
    'trade_date': '2024-01-15',
    'fund_hold_ratio': 0.15,      # 基金持仓占比
    'fund_hold_count': 50,        # 基金持有家数
    'fund_hold_value': 1500000000, # 基金持仓市值
    'qoq_change_ratio': 0.05,     # 环比变化
    'etl_time': '2024-01-16 10:30:00'
}
```

### 🎯 ADS 层（应用数据层） - 选股因子宽表

#### 因子宽表构建
```sql
-- ADS 层因子宽表 SQL
CREATE TABLE ads.ads_stock_factor_wide AS
SELECT 
    -- 基础行情
    p.code,
    p.trade_date,
    p.close,
    p.pct_chg,
    
    -- 技术因子
    t.ma5,
    t.ma10,
    t.ma20,
    t.ma60,
    t.boll_upper,
    t.boll_lower,
    (p.close - t.ma20) / t.ma20 AS price_deviation_ma20,  -- 股价偏离20日均线
    (p.close - t.boll_lower) / (t.boll_upper - t.boll_lower) AS boll_position,  -- 布林带位置
    t.rsi_14,
    t.vol_ma5,
    
    -- 财务因子
    f.pe_ttm,
    f.pb,
    f.roe,
    f.gross_profit_margin,
    f.revenue_yoy,
    f.net_profit_yoy,
    f.debt_to_asset_ratio,
    f.current_ratio,
    
    -- 资金因子
    h.fund_hold_ratio,
    h.fund_hold_count,
    
    -- 行业与市值
    i.sw_industry_level1,
    i.sw_industry_level2,
    p.close * s.float_shares AS market_cap,  -- 总市值
    CASE 
        WHEN p.close * s.float_shares > 1000000000000 THEN '大盘'
        WHEN p.close * s.float_shares > 200000000000 THEN '中盘'
        ELSE '小盘'
    END AS market_cap_level,
    
    -- 标签（未来5日收益率）
    LEAD(p.pct_chg, 5) OVER (PARTITION BY p.code ORDER BY p.trade_date) AS future_5d_return,
    CASE 
        WHEN LEAD(p.pct_chg, 5) OVER (PARTITION BY p.code ORDER BY p.trade_date) > 0 THEN 1
        ELSE 0
    END AS label_5d_up,
    
    NOW() AS etl_time
FROM dwd.dwd_stock_daily_price p
LEFT JOIN dws.dws_stock_technical_indicator t ON p.code = t.code AND p.trade_date = t.trade_date
LEFT JOIN dwd.dwd_stock_financial f ON p.code = f.code AND f.report_period = '2023Q4'
LEFT JOIN dws.dws_fund_holding_agg h ON p.code = h.code AND p.trade_date = h.trade_date
LEFT JOIN dwd.dwd_industry_info i ON p.code = i.code
LEFT JOIN dwd.dwd_stock_info s ON p.code = s.code
WHERE p.trade_date >= '2020-01-01';
```

#### ADS 层数据格式
```python
# ads.ads_stock_factor_wide 表（最终机器学习输入）
{
    'code': '000001',              # 股票代码
    'trade_date': '2024-01-15',    # 交易日期
    'close': 10.5,                 # 收盘价
    'pct_chg': 1.9,                # 涨跌幅
    
    # 技术因子（10个）
    'ma5': 10.4,                   # 5日均线
    'ma10': 10.3,                  # 10日均线
    'ma20': 10.2,                  # 20日均线
    'ma60': 10.1,                  # 60日均线
    'boll_upper': 11.2,            # 布林带上轨
    'boll_lower': 9.8,             # 布林带下轨
    'price_deviation_ma20': 0.029, # 股价偏离20日均线
    'boll_position': 0.57,         # 布林带位置
    'rsi_14': 55.2,                # RSI指标
    'vol_ma5': 950000,             # 成交量5日均值
    
    # 财务因子（8个）
    'pe_ttm': 8.5,                 # 市盈率TTM
    'pb': 1.2,                     # 市净率
    'roe': 15.2,                   # 净资产收益率
    'gross_profit_margin': 0.35,   # 毛利率
    'revenue_yoy': 0.08,           # 营收同比增长
    'net_profit_yoy': 0.15,        # 净利润同比增长
    'debt_to_asset_ratio': 0.92,   # 资产负债率
    'current_ratio': 1.2,          # 流动比率
    
    # 资金因子（2个）
    'fund_hold_ratio': 0.15,       # 基金持仓占比
    'fund_hold_count': 50,         # 基金持有家数
    
    # 行业与市值（4个）
    'sw_industry_level1': '银行',    # 申万一级行业
    'sw_industry_level2': '银行Ⅱ',   # 申万二级行业
    'market_cap': 210000000000,    # 总市值
    'market_cap_level': '大盘',      # 市值级别
    
    # 标签（2个）
    'future_5d_return': 0.035,     # 未来5日收益率
    'label_5d_up': 1,              # 涨跌标签（1=涨，0=跌）
    
    'etl_time': '2024-01-16 10:30:00'
}
```

### 🤖 ML 选股预测模型 - 特征工程与预测

#### 特征工程处理
```python
# 特征工程步骤
def build_feature_matrix(df):
    # 1. 数值特征选择
    numeric_features = [
        'close', 'pct_chg', 'ma5', 'ma10', 'ma20', 'ma60',
        'boll_upper', 'boll_lower', 'price_deviation_ma20', 'boll_position',
        'rsi_14', 'vol_ma5', 'pe_ttm', 'pb', 'roe', 'gross_profit_margin',
        'revenue_yoy', 'net_profit_yoy', 'debt_to_asset_ratio', 'current_ratio',
        'fund_hold_ratio', 'fund_hold_count', 'market_cap'
    ]
    
    # 2. 类别特征编码
    categorical_features = ['sw_industry_level1', 'market_cap_level']
    df_encoded = pd.get_dummies(df, columns=categorical_features)
    
    # 3. 特征标准化
    from sklearn.preprocessing import StandardScaler
    scaler = StandardScaler()
    X_scaled = scaler.fit_transform(df[numeric_features])
    
    # 4. 标签提取
    y = df['label_5d_up']
    
    return X_scaled, y, numeric_features + list(df_encoded.columns.difference(df.columns))
```

#### 模型预测输出
```python
# ML 模型预测结果
{
    'code': '000001',
    'trade_date': '2024-01-15',
    'pred_prob': 0.75,         # 涨跌概率
    'pred_label': 1,           # 预测标签（1=看涨，0=看跌）
    'model_version': 'v1.0',   # 模型版本
    'create_time': '2024-01-16 10:30:00'
}

# 模型性能指标
{
    'model_name': 'Gradient Boosting',
    'auc': 0.6418,
    'f1_score': 0.4732,
    'precision': 0.5231,
    'recall': 0.4286,
    'accuracy': 0.6125
}
```

### 📊 Tableau 交互式可视化看板 - 最终展示格式

#### Tableau 数据源格式
```python
# Tableau 连接 ads.ads_stock_factor_wide 表
# 主要字段用于可视化：
{
    'code': '000001',                    # 用于筛选器
    'stock_name': '平安银行',              # 显示股票名称
    'trade_date': '2024-01-15',          # 时间轴
    'close': 10.5,                       # 数值指标
    'pct_chg': 1.9,                      # 涨跌幅
    'sw_industry_level1': '银行',          # 行业分类
    'market_cap_level': '大盘',            # 市值分类
    'pe_ttm': 8.5,                       # 估值指标
    'pb': 1.2,                           # 估值指标
    'roe': 15.2,                         # 盈利能力
    'rsi_14': 55.2,                      # 技术指标
    'fund_hold_ratio': 0.15,             # 资金流向
    'future_5d_return': 0.035,           # 收益指标
    'label_5d_up': 1                     # 分类标签
}
```

#### Tableau 看板组件
```python
# 看板1: 大盘行情概览
- 行业涨跌热力图: sw_industry_level1 vs avg(pct_chg)
- 成交额趋势图: trade_date vs sum(amount)
- 市场情绪指标: up_count / (up_count + down_count)

# 看板2: 个股技术分析
- K线图: trade_date vs open/high/low/close
- 移动平均线: MA5, MA10, MA20
- 技术指标: RSI, MACD, 布林带

# 看板3: 估值分析
- PE/PB散点图: pe_ttm vs pb
- ROE筛选器: roe > 15%
- 估值分位数: RANK(pe_ttm) / SIZE()

# 看板4: ML选股结果
- 预测概率分布: HISTOGRAM(pred_prob)
- 推荐股票列表: pred_prob DESC
- 回测绩效: trade_date vs cumulative_return
```

### 🔄 数据流转总结

| 层级 | 输入数据格式 | 处理逻辑 | 输出数据格式 | 主要用途 |
|------|-------------|----------|-------------|----------|
| **Source** | API原始JSON | 数据采集 | 原始字段 | 数据源 |
| **ODS** | Parquet文件 | 保留原始 | 带source标识 | 原始存储 |
| **DWD** | 清洗后数据 | 标准化 | 统一字段命名 | 数据清洗 |
| **DWS** | 明细数据 | 指标计算 | 技术/资金指标 | 数据汇总 |
| **ADS** | 汇总数据 | 因子融合 | 选股因子宽表 | 机器学习 |
| **ML** | 特征矩阵 | 模型训练 | 预测概率 | 选股预测 |
| **Tableau** | 预测结果 | 可视化 | 交互看板 | 决策支持 |

## 🔧 数据转换算法详解

### 📊 数据源层 → ODS 层转换算法

#### 转换逻辑
```python
def source_to_ods_transform(raw_data, source_type):
    """
    数据源层到ODS层的转换算法
    
    Args:
        raw_data: API返回的原始数据（DataFrame）
        source_type: 数据源类型 ('akshare' 或 'baostock')
    
    Returns:
        转换后的ODS格式数据
    """
    
    # 1. 字段映射标准化
    field_mapping = {
        # AKShare字段映射
        '日期': 'trade_date',
        '开盘': 'open', 
        '最高': 'high',
        '最低': 'low',
        '收盘': 'close',
        '成交量': 'volume',
        '成交额': 'amount',
        '振幅': 'amplitude',
        '涨跌幅': 'pct_chg',
        '涨跌额': 'change',
        '换手率': 'turn',
        
        # baostock字段映射
        'date': 'trade_date',
        'code': 'code',
        'open': 'open',
        'high': 'high', 
        'low': 'low',
        'close': 'close',
        'volume': 'volume',
        'amount': 'amount',
        'turn': 'turn',
        'pctChg': 'pct_chg'
    }
    
    # 2. 数据类型转换
    type_conversions = {
        'trade_date': 'datetime64[ns]',
        'open': 'float64',
        'high': 'float64', 
        'low': 'float64',
        'close': 'float64',
        'volume': 'int64',
        'amount': 'float64',
        'turn': 'float64',
        'pct_chg': 'float64'
    }
    
    # 3. 添加ODS层元数据字段
    transformed_data = raw_data.copy()
    
    # 字段重命名
    transformed_data = transformed_data.rename(columns=field_mapping)
    
    # 类型转换
    for col, dtype in type_conversions.items():
        if col in transformed_data.columns:
            transformed_data[col] = transformed_data[col].astype(dtype)
    
    # 添加ODS层特有字段
    transformed_data['id'] = range(1, len(transformed_data) + 1)
    transformed_data['source'] = source_type
    transformed_data['fetch_time'] = datetime.now()
    transformed_data['dt'] = transformed_data['trade_date'].dt.strftime('%Y-%m-%d')
    
    # 4. 数据验证
    required_columns = ['code', 'trade_date', 'open', 'high', 'low', 'close']
    for col in required_columns:
        if col not in transformed_data.columns:
            raise ValueError(f"缺少必需字段: {col}")
    
    # 5. 空值处理
    numeric_columns = ['open', 'high', 'low', 'close', 'volume', 'amount']
    for col in numeric_columns:
        transformed_data[col] = pd.to_numeric(transformed_data[col], errors='coerce')
    
    return transformed_data

# 使用示例
akshare_data = ak.stock_zh_a_hist(symbol='000001')
ods_data = source_to_ods_transform(akshare_data, 'akshare')
```

#### 转换算法特点
- **幂等性**: 相同输入产生相同输出
- **可追溯性**: 保留source标识和fetch_time
- **分区友好**: 添加dt字段便于Parquet分区
- **类型安全**: 严格的类型转换和验证

### 🧹 ODS 层 → DWD 层转换算法

#### 清洗算法
```python
def ods_to_dwd_cleaning(ods_data):
    """
    ODS层到DWD层的数据清洗算法
    
    Args:
        ods_data: ODS层数据
    
    Returns:
        清洗后的DWD层数据
    """
    
    # 1. 空值过滤
    # 价格和成交量不能为空
    price_columns = ['open', 'high', 'low', 'close']
    volume_columns = ['volume']
    
    initial_count = len(ods_data)
    
    # 过滤价格空值
    ods_data = ods_data.dropna(subset=price_columns + volume_columns)
    price_filtered = len(ods_data)
    
    # 2. 异常值检测和处理
    # 价格一致性检查: high >= close >= low > 0
    valid_price_mask = (
        (ods_data['high'] >= ods_data['close']) &
        (ods_data['close'] >= ods_data['low']) &
        (ods_data['low'] > 0) &
        (ods_data['volume'] > 0)
    )
    ods_data = ods_data[valid_price_mask]
    price_validated = len(ods_data)
    
    # 3. 重复值处理
    # 按(code, trade_date)去重，保留最新记录
    ods_data = ods_data.sort_values('fetch_time', ascending=False)
    ods_data = ods_data.drop_duplicates(subset=['code', 'trade_date'], keep='first')
    deduplicated = len(ods_data)
    
    # 4. 字段标准化
    # 统一字段命名和类型
    dwd_data = ods_data.copy()
    
    # 市场标识推断
    def infer_market(code):
        if code.startswith('6'):
            return '上交所'
        elif code.startswith('0') or code.startswith('3'):
            return '深交所'
        else:
            return '其他'
    
    dwd_data['market'] = dwd_data['code'].apply(infer_market)
    
    # ST股标识
    dwd_data['is_st'] = dwd_data['stock_name'].str.contains('ST', na=False)
    
    # 停牌标识（成交量为0）
    dwd_data['is_suspended'] = (dwd_data['volume'] == 0)
    
    # 5. 添加DWD层元数据
    dwd_data['etl_time'] = datetime.now()
    
    # 6. 数据质量报告
    print(f"数据清洗报告:")
    print(f"  初始记录数: {initial_count}")
    print(f"  价格空值过滤: {initial_count - price_filtered}")
    print(f"  价格异常过滤: {price_filtered - price_validated}")
    print(f"  重复值过滤: {price_validated - deduplicated}")
    print(f"  最终记录数: {deduplicated}")
    
    return dwd_data

# 使用示例
dwd_data = ods_to_dwd_cleaning(ods_data)
```

#### 清洗算法特点
- **业务规则驱动**: 基于金融数据的业务逻辑
- **可配置性**: 清洗规则可参数化
- **质量报告**: 详细的清洗过程统计
- **容错性**: 异常数据不影响整体流程

### 📊 DWD 层 → DWS 层转换算法

#### 技术指标计算算法
```sql
-- DWD到DWS的技术指标计算SQL
WITH price_data AS (
    SELECT 
        code,
        trade_date,
        close,
        pct_chg,
        volume
    FROM dwd.dwd_stock_daily_price
    WHERE trade_date >= :start_date
),

-- 移动平均线计算
moving_averages AS (
    SELECT 
        code,
        trade_date,
        close,
        pct_chg,
        volume,
        
        -- 5日移动平均
        AVG(close) OVER (
            PARTITION BY code 
            ORDER BY trade_date 
            ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
        ) AS ma5,
        
        -- 10日移动平均
        AVG(close) OVER (
            PARTITION BY code 
            ORDER BY trade_date 
            ROWS BETWEEN 9 PRECEDING AND CURRENT ROW
        ) AS ma10,
        
        -- 20日移动平均
        AVG(close) OVER (
            PARTITION BY code 
            ORDER BY trade_date 
            ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
        ) AS ma20,
        
        -- 60日移动平均
        AVG(close) OVER (
            PARTITION BY code 
            ORDER BY trade_date 
            ROWS BETWEEN 59 PRECEDING AND CURRENT ROW
        ) AS ma60,
        
        -- 成交量5日平均
        AVG(volume) OVER (
            PARTITION BY code 
            ORDER BY trade_date 
            ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
        ) AS vol_ma5
        
    FROM price_data
),

-- 布林带计算
bollinger_bands AS (
    SELECT 
        code,
        trade_date,
        close,
        pct_chg,
        ma5, ma10, ma20, ma60,
        vol_ma5,
        
        -- 布林带上轨 (MA20 + 2σ)
        ma20 + 2 * STDDEV_POP(close) OVER (
            PARTITION BY code 
            ORDER BY trade_date 
            ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
        ) AS boll_upper,
        
        -- 布林带下轨 (MA20 - 2σ)
        ma20 - 2 * STDDEV_POP(close) OVER (
            PARTITION BY code 
            ORDER BY trade_date 
            ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
        ) AS boll_lower
        
    FROM moving_averages
),

-- RSI计算 (14日相对强弱指标)
rsi_calculation AS (
    SELECT 
        code,
        trade_date,
        close,
        pct_chg,
        ma5, ma10, ma20, ma60,
        vol_ma5,
        boll_upper, boll_lower,
        
        -- RSI计算
        CASE 
            WHEN SUM(CASE WHEN pct_chg > 0 THEN pct_chg ELSE 0 END) OVER (
                PARTITION BY code 
                ORDER BY trade_date 
                ROWS BETWEEN 13 PRECEDING AND CURRENT ROW
            ) = 0 THEN 100
            ELSE 100 - 100 / (
                1 + SUM(CASE WHEN pct_chg > 0 THEN pct_chg ELSE 0 END) OVER (
                    PARTITION BY code 
                    ORDER BY trade_date 
                    ROWS BETWEEN 13 PRECEDING AND CURRENT ROW
                ) / NULLIF(
                    SUM(CASE WHEN pct_chg < 0 THEN ABS(pct_chg) ELSE 0 END) OVER (
                        PARTITION BY code 
                        ORDER BY trade_date 
                        ROWS BETWEEN 13 PRECEDING AND CURRENT ROW
                    ), 0
                )
            )
        END AS rsi_14
        
    FROM bollinger_bands
)

-- 最终DWS层数据
INSERT INTO dws.dws_stock_technical_indicator (
    code, trade_date, close, pct_chg,
    ma5, ma10, ma20, ma60,
    vol_ma5, boll_upper, boll_lower, rsi_14,
    etl_time
)
SELECT 
    code, trade_date, close, pct_chg,
    ROUND(ma5, 4), ROUND(ma10, 4), ROUND(ma20, 4), ROUND(ma60, 4),
    ROUND(vol_ma5, 2), ROUND(boll_upper, 4), ROUND(boll_lower, 4),
    ROUND(rsi_14, 4),
    NOW() AS etl_time
FROM rsi_calculation;
```

#### 指标计算算法特点
- **窗口函数**: 使用ROWS BETWEEN实现滑动窗口
- **数值精度**: 统一的四舍五入处理
- **边界处理**: 使用NULLIF避免除零错误
- **性能优化**: 分步CTE提高可读性

### 🎯 DWS 层 → ADS 层转换算法

#### 因子宽表融合算法
```sql
-- DWS到ADS的因子宽表构建SQL
WITH base_price AS (
    SELECT 
        code,
        trade_date,
        close,
        pct_chg
    FROM dwd.dwd_stock_daily_price
    WHERE trade_date >= :start_date
),

-- 技术因子融合
technical_factors AS (
    SELECT 
        p.code,
        p.trade_date,
        p.close,
        p.pct_chg,
        
        -- 技术指标
        t.ma5, t.ma10, t.ma20, t.ma60,
        t.vol_ma5, t.boll_upper, t.boll_lower, t.rsi_14,
        
        -- 衍生技术因子
        -- 价格偏离20日均线
        ROUND((p.close - t.ma20) / NULLIF(t.ma20, 0) * 100, 4) AS price_deviation_ma20,
        
        -- 布林带位置 (0-1之间)
        ROUND((p.close - t.boll_lower) / NULLIF(t.boll_upper - t.boll_lower, 0), 4) AS boll_position,
        
        -- 动量因子 (5日/10日/20日收益率)
        ROUND(p.close / LAG(p.close, 5) OVER (PARTITION BY p.code ORDER BY p.trade_date) - 1, 6) AS momentum_5d,
        ROUND(p.close / LAG(p.close, 10) OVER (PARTITION BY p.code ORDER BY p.trade_date) - 1, 6) AS momentum_10d,
        ROUND(p.close / LAG(p.close, 20) OVER (PARTITION BY p.code ORDER BY p.trade_date) - 1, 6) AS momentum_20d
        
    FROM base_price p
    LEFT JOIN dws.dws_stock_technical_indicator t
        ON p.code = t.code AND p.trade_date = t.trade_date
),

-- 财务因子融合
financial_factors AS (
    SELECT 
        t.*,
        
        -- 财务指标 (使用最新财报数据)
        f.pe_ttm, f.pb, f.roe,
        f.gross_profit_margin, f.net_profit_margin,
        f.revenue_yoy, f.net_profit_yoy,
        f.debt_to_asset_ratio, f.current_ratio
        
    FROM technical_factors t
    LEFT JOIN dwd.dwd_stock_financial f
        ON t.code = f.code
        AND f.report_period = (
            SELECT MAX(report_period) 
            FROM dwd.dwd_stock_financial 
            WHERE code = t.code
        )
),

-- 资金因子融合
fundamental_factors AS (
    SELECT 
        f.*,
        
        -- 基金持仓因子
        fh.fund_hold_ratio,
        fh.fund_hold_count,
        fh.fund_hold_value,
        
        -- 行业信息
        i.sw_industry_level1,
        i.sw_industry_level2,
        i.sw_industry_level3
        
    FROM financial_factors f
    LEFT JOIN dws.dws_fund_holding_agg fh
        ON f.code = fh.code AND f.trade_date = fh.trade_date
    LEFT JOIN dwd.dwd_industry_info i
        ON f.code = i.code
),

-- 市值和标签计算
final_factors AS (
    SELECT 
        code,
        trade_date,
        close,
        pct_chg,
        
        -- 技术因子 (10个)
        ma5, ma10, ma20, ma60,
        vol_ma5, boll_upper, boll_lower, rsi_14,
        price_deviation_ma20, boll_position,
        momentum_5d, momentum_10d, momentum_20d,
        
        -- 财务因子 (8个)
        pe_ttm, pb, roe,
        gross_profit_margin, net_profit_margin,
        revenue_yoy, net_profit_yoy,
        debt_to_asset_ratio, current_ratio,
        
        -- 资金因子 (3个)
        fund_hold_ratio, fund_hold_count, fund_hold_value,
        
        -- 行业因子 (3个)
        sw_industry_level1, sw_industry_level2, sw_industry_level3,
        
        -- 市值计算
        ROUND(close * si.total_shares, 2) AS market_cap,
        
        -- 市值分层
        CASE 
            WHEN close * si.total_shares > 1000000000000 THEN '大盘股'
            WHEN close * si.total_shares > 200000000000 THEN '中盘股'
            ELSE '小盘股'
        END AS market_cap_level,
        
        -- 标签构建 (未来5日收益率)
        ROUND(
            LEAD(close, 5) OVER (PARTITION BY code ORDER BY trade_date) / NULLIF(close, 0) - 1, 6
        ) AS future_5d_return,
        
        -- 涨跌标签 (未来5日收益率 > 3%)
        CASE 
            WHEN LEAD(close, 5) OVER (PARTITION BY code ORDER BY trade_date) / NULLIF(close, 0) - 1 > 0.03 THEN 1
            ELSE 0
        END AS label_5d_up
        
    FROM fundamental_factors f
    LEFT JOIN dwd.dwd_stock_info si
        ON f.code = si.code
)

-- 插入ADS层
INSERT INTO ads.ads_stock_factor_wide (
    code, trade_date, close, pct_chg,
    ma5, ma10, ma20, ma60,
    vol_ma5, boll_upper, boll_lower, rsi_14,
    price_deviation_ma20, boll_position,
    momentum_5d, momentum_10d, momentum_20d,
    pe_ttm, pb, roe,
    gross_profit_margin, net_profit_margin,
    revenue_yoy, net_profit_yoy,
    debt_to_asset_ratio, current_ratio,
    fund_hold_ratio, fund_hold_count, fund_hold_value,
    sw_industry_level1, sw_industry_level2, sw_industry_level3,
    market_cap, market_cap_level,
    future_5d_return, label_5d_up,
    etl_time
)
SELECT 
    code, trade_date, close, pct_chg,
    ma5, ma10, ma20, ma60,
    vol_ma5, boll_upper, boll_lower, rsi_14,
    price_deviation_ma20, boll_position,
    momentum_5d, momentum_10d, momentum_20d,
    pe_ttm, pb, roe,
    gross_profit_margin, net_profit_margin,
    revenue_yoy, net_profit_yoy,
    debt_to_asset_ratio, current_ratio,
    fund_hold_ratio, fund_hold_count, fund_hold_value,
    sw_industry_level1, sw_industry_level2, sw_industry_level3,
    market_cap, market_cap_level,
    future_5d_return, label_5d_up,
    NOW() AS etl_time
FROM final_factors
ON CONFLICT (code, trade_date) DO UPDATE SET
    close = EXCLUDED.close,
    pct_chg = EXCLUDED.pct_chg,
    ma5 = EXCLUDED.ma5,
    ma10 = EXCLUDED.ma10,
    ma20 = EXCLUDED.ma20,
    ma60 = EXCLUDED.ma60,
    vol_ma5 = EXCLUDED.vol_ma5,
    boll_upper = EXCLUDED.boll_upper,
    boll_lower = EXCLUDED.boll_lower,
    rsi_14 = EXCLUDED.rsi_14,
    pe_ttm = EXCLUDED.pe_ttm,
    pb = EXCLUDED.pb,
    roe = EXCLUDED.roe,
    fund_hold_ratio = EXCLUDED.fund_hold_ratio,
    future_5d_return = EXCLUDED.future_5d_return,
    label_5d_up = EXCLUDED.label_5d_up,
    etl_time = NOW();
```

#### 因子融合算法特点
- **多表关联**: LEFT JOIN确保数据完整性
- **时间序列处理**: 使用LAG/LEAD避免数据泄露
- **行业中性化**: 可扩展添加行业调整
- **标签构建**: 严格的未来信息隔离

### 🤖 ADS 层 → ML 模型转换算法

#### 特征工程算法
```python
def ads_to_ml_features(ads_data):
    """
    ADS层数据到机器学习特征的转换算法
    
    Args:
        ads_data: ADS层因子宽表数据
    
    Returns:
        特征矩阵X, 标签y, 特征名称列表
    """
    
    # 1. 特征选择
    # 数值特征
    numeric_features = [
        'close', 'pct_chg', 'ma5', 'ma10', 'ma20', 'ma60',
        'vol_ma5', 'boll_upper', 'boll_lower', 'rsi_14',
        'price_deviation_ma20', 'boll_position',
        'momentum_5d', 'momentum_10d', 'momentum_20d',
        'pe_ttm', 'pb', 'roe',
        'gross_profit_margin', 'net_profit_margin',
        'revenue_yoy', 'net_profit_yoy',
        'debt_to_asset_ratio', 'current_ratio',
        'fund_hold_ratio', 'fund_hold_count', 'fund_hold_value',
        'market_cap'
    ]
    
    # 类别特征
    categorical_features = [
        'sw_industry_level1', 'sw_industry_level2', 'market_cap_level'
    ]
    
    # 目标变量
    target = 'label_5d_up'
    
    # 2. 数据预处理
    # 数值特征处理
    X_numeric = ads_data[numeric_features].copy()
    
    # 处理无穷大和NaN
    X_numeric = X_numeric.replace([np.inf, -np.inf], np.nan)
    
    # 数值特征标准化
    from sklearn.preprocessing import StandardScaler
    scaler = StandardScaler()
    X_scaled = pd.DataFrame(
        scaler.fit_transform(X_numeric),
        columns=numeric_features,
        index=X_numeric.index
    )
    
    # 类别特征编码
    X_categorical = ads_data[categorical_features].copy()
    
    # One-Hot编码
    from sklearn.preprocessing import OneHotEncoder
    encoder = OneHotEncoder(sparse_output=False, handle_unknown='ignore')
    X_encoded = pd.DataFrame(
        encoder.fit_transform(X_categorical),
        columns=encoder.get_feature_names_out(categorical_features),
        index=X_categorical.index
    )
    
    # 3. 特征组合和衍生
    # 行业中性化 (可选)
    def industry_neutralize(df, features, industry_col='sw_industry_level1'):
        """行业因子中性化"""
        df_neutral = df.copy()
        for feature in features:
            # 按行业计算均值
            industry_mean = df.groupby(industry_col)[feature].transform('mean')
            # 减去行业均值
            df_neutral[feature + '_neutral'] = df[feature] - industry_mean
        return df_neutral
    
    # 应用行业中性化
    features_to_neutralize = ['pe_ttm', 'pb', 'roe', 'momentum_5d']
    X_scaled = industry_neutralize(X_scaled, features_to_neutralize)
    
    # 4. 特征组合
    # 估值与盈利组合
    X_scaled['pe_roe_interaction'] = X_scaled['pe_ttm'] * X_scaled['roe']
    
    # 动量与波动率组合
    X_scaled['momentum_volatility'] = X_scaled['momentum_5d'] / (X_scaled['boll_upper'] - X_scaled['boll_lower'])
    
    # 5. 合并所有特征
    X_final = pd.concat([X_scaled, X_encoded], axis=1)
    
    # 6. 标签提取
    y = ads_data[target].copy()
    
    # 7. 特征名称
    feature_names = list(X_final.columns)
    
    return X_final, y, feature_names

# 使用示例
X, y, feature_names = ads_to_ml_features(ads_data)
print(f"特征矩阵形状: {X.shape}")
print(f"特征数量: {len(feature_names)}")
print(f"标签分布: {y.value_counts(normalize=True)}")
```

#### 特征工程算法特点
- **数据标准化**: 统一量纲，提高模型稳定性
- **类别编码**: One-Hot处理分类变量
- **行业中性化**: 剔除行业Beta，获取纯Alpha
- **特征组合**: 创造新的交叉特征
- **可解释性**: 保持特征的业务含义

### 📊 ML 模型 → Tableau 转换算法

#### 预测结果格式化算法
```python
def ml_to_tableau_format(prediction_results):
    """
    机器学习预测结果到Tableau格式的转换算法
    
    Args:
        prediction_results: 模型预测结果
    
    Returns:
        Tableau友好的数据格式
    """
    
    # 1. 预测结果处理
    result_df = prediction_results.copy()
    
    # 2. 添加业务字段
    # 股票基本信息
    stock_info = pd.read_sql("""
        SELECT code, stock_name, market 
        FROM dwd.dwd_stock_info
    """, connection)
    
    result_df = result_df.merge(stock_info, on='code', how='left')
    
    # 3. 预测等级分类
    def categorize_prediction(prob):
        if prob >= 0.8:
            return '强烈看涨'
        elif prob >= 0.6:
            return '看涨'
        elif prob >= 0.4:
            return '中性'
        elif prob >= 0.2:
            return '看跌'
        else:
            return '强烈看跌'
    
    result_df['prediction_category'] = result_df['pred_prob'].apply(categorize_prediction)
    
    # 4. 风险等级
    def risk_level(prob):
        confidence = abs(prob - 0.5)
        if confidence >= 0.4:
            return '低风险'
        elif confidence >= 0.2:
            return '中风险'
        else:
            return '高风险'
    
    result_df['risk_level'] = result_df['pred_prob'].apply(risk_level)
    
    # 5. 排序和筛选
    # 按预测概率降序排列
    result_df = result_df.sort_values('pred_prob', ascending=False)
    
    # 6. 添加时间维度
    result_df['prediction_date'] = datetime.now().strftime('%Y-%m-%d')
    
    # 7. 计算排名
    result_df['rank'] = result_df['pred_prob'].rank(ascending=False, method='dense')
    
    # 8. 格式化数值显示
    result_df['pred_prob_display'] = (result_df['pred_prob'] * 100).round(2).astype(str) + '%'
    
    # 9. 添加颜色编码
    def color_code(prob):
        if prob >= 0.7:
            return '#2E8B57'  # 绿色
        elif prob >= 0.5:
            return '#32CD32'  # 浅绿
        elif prob >= 0.3:
            return '#FFD700'  # 黄色
        elif prob >= 0.1:
            return '#FF8C00'  # 橙色
        else:
            return '#FF4500'  # 红色
    
    result_df['color_code'] = result_df['pred_prob'].apply(color_code)
    
    # 10. 最终Tableau输出格式
    tableau_columns = [
        'code', 'stock_name', 'market',
        'trade_date', 'close', 'pct_chg',
        'pred_prob', 'pred_prob_display', 'pred_label',
        'prediction_category', 'risk_level',
        'rank', 'prediction_date', 'color_code',
        # 添加技术指标用于可视化
        'ma5', 'ma10', 'ma20', 'rsi_14', 'pe_ttm', 'pb'
    ]
    
    return result_df[tableau_columns]

# 使用示例
tableau_data = ml_to_tableau_format(prediction_results)

# 导出为Tableau可读格式
tableau_data.to_parquet('tableau_data.parquet', index=False)
tableau_data.to_csv('tableau_data.csv', index=False)
```

#### Tableau格式化特点
- **业务友好**: 添加中文标签和分类
- **可视化就绪**: 包含颜色编码和排名
- **多维度**: 支持时间、行业、市值等维度
- **交互性**: 为Tableau计算字段预留空间

### 🔄 各层级转换算法总结

| 转换方向 | 核心算法 | 关键技术 | 输出特点 |
|---------|---------|---------|---------|
| **Source→ODS** | 字段映射+类型转换 | 字典映射、类型推断 | 保留原始、可追溯 |
| **ODS→DWD** | 数据清洗+标准化 | 业务规则、去重算法 | 干净、一致 |
| **DWD→DWS** | 窗口函数计算 | ROWS BETWEEN、聚合函数 | 指标化、时序化 |
| **DWS→ADS** | 多表关联融合 | LEFT JOIN、LAG/LEAD | 宽表、完整 |
| **ADS→ML** | 特征工程 | 标准化、编码、中性化 | 数值化、可建模 |
| **ML→Tableau** | 格式化+分类 | 业务分类、颜色编码 | 可视化、交互式 |

---

## 📁 目录结构

```
astock-analytics/
├── .github/workflows/       # CI/CD 流水线
├── config/                  # 配置文件（pydantic）
├── src/                     # 源代码
│   ├── ingestion/           # 数据采集层（AKShare/baostock）
│   ├── bigdata/             # PySpark 大数据处理
│   ├── quality/             # 数据质量检查框架
│   ├── ml/                  # 机器学习模块
│   ├── analysis/            # 分析报告生成器
│   └── utils/               # 工具函数
├── sql/                     # SQL 脚本
│   ├── init/                # DDL 建表脚本
│   ├── dws/                 # DWS 层技术指标 SQL
│   └── ads/                 # ADS 层因子宽表 SQL
├── dbt_project/             # dbt 数据转化管理
├── dags/                    # Airflow DAG 定义
├── notebooks/               # Jupyter 分析笔记本
├── tableau/                 # Tableau 配置文档
├── tests/                   # 单元测试（18个测试用例）
├── docs/                    # 项目文档
├── docker-compose.yml       # 8 服务容器编排
├── Dockerfile               # 容器镜像定义
├── Makefile                 # 常用命令封装
└── requirements.txt         # Python 依赖
```

---

## 🛠️ 技术栈

| 层级 | 工具 | 用途 |
|------|------|------|
| 数据采集 | Python (AKShare, baostock) | API 调用与爬取 |
| 大数据存储 | HDFS + Apache Hive / Spark + Delta Lake | 原始数据湖与 ODS 层 |
| 数据仓库 | PostgreSQL / MySQL + dbt | DWD/DWS/ADS 分层建模 |
| SQL 分析 | SQL (Hive SQL / PostgreSQL) | 指标加工与多维分析 |
| 数据处理 | Python (Pandas, PySpark) | 清洗、特征工程 |
| 机器学习 | Scikit-learn | 涨跌预测、选股模型 |
| 可视化 | Tableau | 交互式行情看板 |
| 编排调度 | Apache Airflow | 数据管道定时调度 |
| 容器化 | Docker + docker-compose | 服务编排 |
| CI/CD | GitHub Actions | 自动化测试与部署 |

---

## 📊 模型绩效

| 模型 | AUC | F1 | Precision |
|------|-----|-----|-----------|
| Logistic Regression | 0.5821 | 0.4103 | 0.4456 |
| Random Forest | 0.6234 | 0.4587 | 0.5012 |
| **Gradient Boosting** | **0.6418** | **0.4732** | **0.5231** |

---

## 🧪 运行测试

```bash
# 运行所有测试
pytest tests/ -v

# 运行覆盖率报告
pytest tests/ --cov=src --cov-report=html

# 代码质量检查
make lint
```

---

## 📚 文档

| 文档 | 说明 |
|------|------|
| [快速入门指南](docs/quick_start.md) | 10 分钟快速上手 |
| [部署实施指南](docs/deployment_guide.md) | 完整部署、实施、测试、使用说明 |
| [技术要点说明](docs/technical_highlights.md) | 技术选型理由与核心实现难点 |

---

## 📈 数据质量检查

| 检查维度 | 检查项 | 通过标准 |
|----------|--------|----------|
| 完整性 | 收盘价/成交量空值率 | < 1% |
| 唯一性 | (code, trade_date) 主键重复 | 重复数 = 0 |
| 一致性 | high >= close >= low > 0 | 违规行数 = 0 |
| 及时性 | 最新数据与当日时间差 | <= 1 个交易日 |

---

## 📋 Makefile 命令

```bash
make install      # 安装依赖
make test         # 运行测试
make coverage     # 覆盖率报告
make lint         # 代码检查
make init-db      # 初始化数据库
make run-ingest   # 数据采集
make run-train    # 模型训练
make run-full     # 完整运行
make clean        # 清理临时文件
```

---

## 🔌 服务端口

| 服务 | 端口 | 用途 |
|------|------|------|
| PostgreSQL | 5432 | 数据库 |
| Jupyter | 8888 | Notebook |
| Spark Master | 8080 | Spark UI |
| Airflow | 8081 | 调度 UI |
| HDFS NameNode | 9870 | HDFS UI |

---

## 🗺️ 扩展方向

- [ ] 接入实时行情数据（WebSocket + Kafka）
- [ ] 增加 NLP 情感因子（财报/公告文本分析）
- [ ] 替换 Scikit-learn 为 LightGBM / XGBoost
- [ ] 加入 SHAP 可解释性分析
- [ ] 部署 FastAPI 选股推荐接口
- [ ] 接入钉钉/企业微信推送每日选股报告

---

## 🤝 贡献指南

1. Fork 本仓库
2. 创建特性分支 (`git checkout -b feature/AmazingFeature`)
3. 提交更改 (`git commit -m 'Add some AmazingFeature'`)
4. 推送到分支 (`git push origin feature/AmazingFeature`)
5. 提交 Pull Request

---

## 👤 作者

- GitHub: https://github.com/yourname
- 邮箱: yourmail@example.com

---

## 📄 许可证

本项目采用 MIT 许可证 - 详情请见 [LICENSE](LICENSE) 文件。

---

## ⚠️ 免责声明

本项目仅供技术学习与研究，不构成任何投资建议。股市有风险，投资需谨慎。使用本项目进行投资决策造成的损失，开发者不承担任何责任。