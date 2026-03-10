# A股智能数据分析平台 - 项目学习指南

> 本文档专为求职数据分析岗位设计，帮助你通过本项目系统掌握数据分析核心技能。

---

## 一、项目学习价值定位

### 1.1 为什么选择这个项目？

作为数据分析求职作品集，本项目具有以下优势：

| 优势 | 说明 |
|------|------|
| **业务场景真实** | A股数据分析是金融行业真实业务场景，展示业务理解能力 |
| **技术栈完整** | 覆盖数据采集、清洗、分析、建模、可视化全流程 |
| **工程化程度高** | 包含数据质量检查、调度编排、容器化部署 |
| **可量化成果** | 模型AUC、回测收益、数据规模均可量化展示 |

### 1.2 项目对应岗位技能矩阵

```
数据分析岗位 JD 要求          →  本项目对应模块
─────────────────────────────────────────────────────
Python 数据处理              →  src/ingestion/ + src/ml/
SQL 编写与优化               →  sql/ + dbt_project/
数据清洗与预处理              →  src/bigdata/ + src/quality/
数据可视化                    →  notebooks/ + tableau/
统计分析能力                  →  src/analysis/
机器学习应用                  →  src/ml/
业务指标设计                  →  sql/dws/ + sql/ads/
报告撰写能力                  →  src/analysis/report_generator.py
```

---

## 二、核心知识点学习路径

### 2.1 第一阶段：Python 数据处理基础（1-2周）

#### 学习目标
- 掌握 Pandas 数据操作
- 理解数据采集流程
- 熟悉数据存储格式

#### 重点代码文件
```
src/ingestion/fetch_akshare.py    # API 数据采集
src/ingestion/pipeline.py         # ETL 流程
src/utils/db_utils.py             # 数据库操作
```

#### 必学知识点

**1. Pandas 核心操作**
```python
# 数据读取
df = pd.read_csv('data.csv')
df = pd.read_parquet('data.parquet')
df = pd.read_sql('SELECT * FROM table', engine)

# 数据清洗
df.dropna()                    # 删除空值
df.fillna(0)                   # 填充空值
df.drop_duplicates()           # 去重
df.astype({'col': 'int64'})    # 类型转换

# 数据筛选
df[df['price'] > 100]          # 条件筛选
df.query('price > 100')        # query 语法
df.loc[0:10, ['col1', 'col2']] # 标签索引

# 分组聚合
df.groupby('category')['price'].mean()
df.groupby('category').agg({
    'price': ['mean', 'std'],
    'volume': 'sum'
})

# 数据合并
pd.merge(df1, df2, on='key', how='left')
pd.concat([df1, df2], axis=0)
```

**2. 数据采集实践**
```python
# 练习：获取股票数据
import akshare as ak
import baostock as bs

# AKShare 获取股票列表
stock_list = ak.stock_info_a_code_name()

# baostock 获取历史行情
bs.login()
rs = bs.query_history_k_data_plus(
    code="sh.000001",
    fields="date,code,open,high,low,close,volume",
    start_date='2023-01-01',
    end_date='2023-12-31'
)
```

#### 练习任务
1. 使用 AKShare 获取某只股票近一年的日线数据
2. 计算该股票的日均成交量、最大涨跌幅、波动率
3. 将数据保存为 Parquet 格式

---

### 2.2 第二阶段：SQL 数据分析（1-2周）

#### 学习目标
- 掌握 SQL 窗口函数
- 理解数据仓库分层设计
- 熟悉复杂查询优化

#### 重点代码文件
```
sql/init/create_tables.sql              # DDL 建表
sql/dws/dws_technical_indicators.sql    # 窗口函数
sql/ads/ads_stock_factor_wide_table.sql # 多表关联
dbt_project/models/                     # dbt 模型
```

#### 必学知识点

**1. 窗口函数（面试高频）**
```sql
-- 移动平均线
SELECT 
    code,
    trade_date,
    close,
    AVG(close) OVER (
        PARTITION BY code 
        ORDER BY trade_date 
        ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
    ) AS ma5
FROM stock_daily_price;

-- 排名函数
SELECT 
    code,
    trade_date,
    pct_chg,
    RANK() OVER (PARTITION BY trade_date ORDER BY pct_chg DESC) AS daily_rank
FROM stock_daily_price;

-- LAG/LEAD 获取前后数据
SELECT 
    code,
    trade_date,
    close,
    LAG(close, 1) OVER (PARTITION BY code ORDER BY trade_date) AS prev_close,
    LEAD(close, 5) OVER (PARTITION BY code ORDER BY trade_date) AS future_close
FROM stock_daily_price;
```

**2. 数据仓库分层理解**
```
ODS (原始层)     → 保留原始数据，不做修改
    ↓
DWD (明细层)     → 清洗、标准化、去重
    ↓
DWS (汇总层)     → 计算指标、聚合统计
    ↓
ADS (应用层)     → 面向业务的数据产品
```

**3. 复杂查询优化**
```sql
-- 使用 CTE 提高可读性
WITH daily_stats AS (
    SELECT 
        code,
        trade_date,
        AVG(close) OVER w AS ma20
    FROM stock_daily_price
    WINDOW w AS (PARTITION BY code ORDER BY trade_date ROWS 19 PRECEDING)
)
SELECT * FROM daily_stats WHERE ma20 > 10;

-- 使用索引加速
CREATE INDEX idx_price_code_date ON stock_daily_price(code, trade_date);
```

#### 练习任务
1. 编写 SQL 计算每只股票的 20 日布林带（上轨、中轨、下轨）
2. 编写 SQL 计算每只股票相对沪深300 的超额收益
3. 使用窗口函数计算每只股票的历史最大回撤

---

### 2.3 第三阶段：数据质量与治理（1周）

#### 学习目标
- 理解数据质量维度
- 掌握数据检查方法
- 建立数据治理意识

#### 重点代码文件
```
src/quality/dq_check.py    # 数据质量检查框架
```

#### 必学知识点

**1. 数据质量四维度**
```
完整性 (Completeness)  → 数据是否缺失
唯一性 (Uniqueness)    → 数据是否重复
一致性 (Consistency)   → 数据是否符合业务规则
及时性 (Timeliness)    → 数据是否准时到达
```

**2. 常见数据质量问题**
```python
# 空值检查
null_ratio = df['column'].isna().sum() / len(df)

# 重复检查
dup_count = df.duplicated(subset=['key']).sum()

# 业务规则检查
invalid = df[(df['high'] < df['low']) | (df['price'] <= 0)]

# 异常值检测
outliers = df[df['value'] > df['value'].quantile(0.99)]
```

#### 练习任务
1. 为股票行情数据设计一套数据质量检查规则
2. 编写代码检测并处理异常数据

---

### 2.4 第四阶段：机器学习应用（2周）

#### 学习目标
- 掌握特征工程方法
- 理解模型训练流程
- 避免数据泄露陷阱

#### 重点代码文件
```
src/ml/feature_engineering.py    # 特征工程
src/ml/model_train.py            # 模型训练
src/ml/backtest.py               # 策略回测
```

#### 必学知识点

**1. 特征工程核心**
```python
# 技术指标特征
df['ma5'] = df['close'].rolling(5).mean()
df['ma20'] = df['close'].rolling(20).mean()
df['rsi'] = calculate_rsi(df['close'], window=14)

# 动量因子
df['momentum_5d'] = df['close'].pct_change(5)

# 行业中性化
industry_mean = df.groupby(['date', 'industry'])['factor'].transform('mean')
df['factor_neutral'] = df['factor'] - industry_mean
```

**2. 防数据泄露（面试必问）**
```python
# ❌ 错误做法：随机划分
from sklearn.model_selection import train_test_split
X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2)

# ✅ 正确做法：时间序列划分
from sklearn.model_selection import TimeSeriesSplit
tscv = TimeSeriesSplit(n_splits=5)
for train_idx, test_idx in tscv.split(X):
    # 训练集时间 < 测试集时间
    pass
```

**3. 模型评估指标**
```python
from sklearn.metrics import (
    accuracy_score,      # 准确率
    precision_score,     # 精确率
    recall_score,        # 召回率
    f1_score,            # F1 分数
    roc_auc_score,       # AUC 值
)

# 金融场景更关注 Precision 和 AUC
```

#### 练习任务
1. 使用本项目数据训练一个股票涨跌预测模型
2. 计算模型的 AUC、Precision、Recall
3. 分析特征重要性，解释模型预测逻辑

---

### 2.5 第五阶段：数据可视化（1周）

#### 学习目标
- 掌握 Tableau 基础操作
- 学会设计数据看板
- 理解可视化最佳实践

#### 重点代码文件
```
notebooks/01_eda_analysis.ipynb    # EDA 分析
notebooks/02_model_analysis.ipynb  # 模型分析
tableau/calculated_fields.md       # Tableau 计算字段
```

#### 必学知识点

**1. 可视化设计原则**
```
对比    → 突出差异
趋势    → 展示变化
分布    → 揭示规律
关系    → 发现相关性
```

**2. 常见图表选择**
```
趋势分析    → 折线图、面积图
对比分析    → 柱状图、条形图
占比分析    → 饼图、环形图、树状图
分布分析    → 直方图、箱线图
关系分析    → 散点图、气泡图、热力图
```

**3. Tableau 计算字段示例**
```
// 涨跌颜色标记
IF [pct_chg] > 0 THEN "上涨" ELSE "下跌" END

// 布林带位置
([close] - [boll_lower]) / ([boll_upper] - [boll_lower])

// 行业排名
RANK(SUM([market_cap]))
```

---

## 三、面试高频问题准备

### 3.1 项目介绍模板

```
【开场】（30秒）
"这个项目是我独立完成的A股数据分析平台，
核心目标是预测股票未来涨跌并生成选股建议。
项目覆盖了从数据采集到模型部署的完整链路。"

【技术亮点】（1分钟）
"技术上有三个亮点：
第一，采用四层数仓架构，ODS→DWD→DWS→ADS，
保证数据可追溯和复用；
第二，使用TimeSeriesSplit防止数据泄露，
这是金融建模最常见的陷阱；
第三，设计了数据质量检查框架，
覆盖完整性、唯一性、一致性、及时性四个维度。"

【业务价值】（30秒）
"最终模型AUC达到0.64，回测年化收益16%，
跑赢沪深300基准约10个百分点。"
```

### 3.2 常见追问及回答

**Q1: 为什么用TimeSeriesSplit而不是KFold？**
```
答：金融数据有时间序列特性，随机划分会导致
测试集包含比训练集更早的数据，这是典型的
数据泄露。TimeSeriesSplit保证测试集时间
严格晚于训练集，符合真实预测场景。
```

**Q2: 如何处理缺失值？**
```
答：我根据缺失原因采用不同策略：
1. 随机缺失：用中位数填充（对异常值鲁棒）
2. 新股缺失：标记为"新股"类别
3. 停牌缺失：前向填充，使用最近有效值
同时记录缺失比例，超过5%会触发告警。
```

**Q3: 你的模型AUC只有0.64，如何提升？**
```
答：确实，预测股价涨跌是高难度任务，
0.64已经显著优于随机猜测的0.5。

可能的提升方向：
1. 特征工程：加入更多因子如资金流、舆情
2. 模型升级：使用LightGBM或深度学习
3. 集成学习：融合多个模型的预测结果
4. 样本优化：解决类别不均衡问题

但要注意避免过拟合，这是量化建模的核心风险。
```

**Q4: 数据量有多大？处理效率如何？**
```
答：目前处理约5000只股票×5年历史数据，
约600万行记录。

处理方案：
1. 存储层：Parquet列式存储，压缩率高
2. 计算层：PySpark分布式处理
3. 增量更新：每日只处理新增分区

单日全量处理约5分钟，增量处理约30秒。
```

---

## 四、技能提升建议

### 4.1 必读书籍

| 书籍 | 重点章节 | 学习目的 |
|------|---------|---------|
| 《Python数据分析》 | 5-8章 | Pandas 核心操作 |
| 《SQL必知必会》 | 全书 | SQL 基础语法 |
| 《机器学习实战》 | 2-3章 | Scikit-learn 使用 |
| 《数据仓库工具箱》 | 1-3章 | 数仓建模理论 |

### 4.2 在线练习平台

| 平台 | 练习内容 |
|------|---------|
| LeetCode Database | SQL 窗口函数题 |
| Kaggle | 数据分析竞赛 |
| 牛客网 | 数据分析笔试题 |
| Tableau Public | 可视化练习 |

### 4.3 项目迭代方向

建议按以下顺序迭代优化项目：

```
Phase 1（当前）→ 基础功能完整
    ↓
Phase 2 → 加入更多因子（资金流、舆情）
    ↓
Phase 3 → 模型升级（LightGBM + SHAP）
    ↓
Phase 4 → 实时化（Kafka + Flink）
    ↓
Phase 5 → 产品化（FastAPI + 前端）
```

---

## 五、每日学习计划建议

### 工作日（2小时/天）

| 时间 | 学习内容 |
|------|---------|
| Day 1-2 | Python 数据处理 + 练习项目代码 |
| Day 3-4 | SQL 窗口函数 + 分析项目 SQL |
| Day 5 | 机器学习基础 + 理解模型代码 |
| Day 6 | 数据可视化 + Tableau 实操 |
| Day 7 | 总结笔记 + 面试问题准备 |

### 周末（4小时/天）

| 时间 | 学习内容 |
|------|---------|
| 上午 | 系统学习理论知识 |
| 下午 | 动手实践项目代码 |
| 晚上 | 整理笔记 + 写博客 |

---

## 六、面试展示策略

### 6.1 简历项目描述模板

```
A股智能数据分析平台 | 独立开发 | 2024.01-至今

项目描述：
基于 Python + SQL + Spark + Scikit-learn 构建的端到端数据分析平台，
实现从数据采集到模型预测的完整链路。

技术栈：Python、SQL、PySpark、PostgreSQL、Scikit-learn、Tableau、Airflow

主要工作：
• 设计四层数仓架构(ODS/DWD/DWS/ADS)，处理约600万行股票历史数据
• 使用 PySpark 进行分布式数据清洗，实现增量更新，处理效率提升80%
• 设计数据质量检查框架，覆盖完整性/唯一性/一致性/及时性四个维度
• 构建特征工程管道，计算20+技术因子和财务因子，实现行业中性化
• 使用 TimeSeriesSplit 训练 GBDT 分类模型，AUC 达到 0.64
• 设计回测框架，策略年化收益16%，最大回撤18%

项目成果：
• 完整掌握数据分析全流程，独立完成代码开发约4000行
• 通过 Tableau 构建交互式数据看板，直观展示分析结果
```

### 6.2 GitHub 项目展示

确保 GitHub 仓库包含：
- ✅ 完整的 README.md（带徽章）
- ✅ 清晰的目录结构
- ✅ 可运行的示例代码
- ✅ 详细的技术文档
- ✅ 测试用例和覆盖率报告

---

## 七、总结

通过本项目学习，你将掌握：

1. **Python 数据处理** - Pandas/NumPy 熟练应用
2. **SQL 分析能力** - 窗口函数/复杂查询/性能优化
3. **数据治理意识** - 质量检查/数据清洗/规范设计
4. **机器学习应用** - 特征工程/模型训练/评估优化
5. **数据可视化** - Tableau 看板设计/图表选择
6. **工程化思维** - 代码规范/测试覆盖/文档编写

这些技能正是数据分析岗位的核心要求，祝你求职顺利！