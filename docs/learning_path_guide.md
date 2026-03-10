# A股智能数据分析平台 - 学习路径指南

> 本文档为数据分析初学者提供系统的学习路径，帮助你通过项目实践掌握数据分析岗位所需的核心技能。

---

## 一、学习目标与能力矩阵

### 1.1 数据分析岗位核心能力要求

| 能力维度 | 具体技能 | 项目对应模块 | 掌握程度 |
|---------|---------|-------------|---------|
| **数据获取** | API调用、数据爬取、数据库查询 | 数据采集模块 | 熟练 |
| **数据处理** | 数据清洗、ETL流程、数据建模 | DWD/DWS层 | 熟练 |
| **数据分析** | SQL分析、统计分析、业务理解 | SQL脚本、特征工程 | 熟练 |
| **机器学习** | 特征工程、模型训练、评估优化 | ML模块 | 掌握 |
| **数据可视化** | Tableau、图表设计、看板制作 | 可视化模块 | 掌握 |
| **工程能力** | 代码规范、测试、部署 | 工程化模块 | 了解 |
| **业务理解** | 金融知识、投资逻辑、风险控制 | 项目整体 | 理解 |

### 1.2 学习阶段划分

```mermaid
gantt
    title 数据分析学习路径
    dateFormat  YYYY-MM-DD
    section 基础阶段
    Python基础       :2024-01-01, 30d
    SQL基础         :2024-01-15, 25d
    Pandas操作      :2024-02-01, 20d
    
    section 进阶阶段
    数据采集        :2024-02-15, 15d
    数据清洗        :2024-03-01, 20d
    SQL分析         :2024-03-15, 25d
    
    section 高级阶段
    机器学习        :2024-04-01, 30d
    Tableau可视化  :2024-04-20, 20d
    项目实战        :2024-05-01, 30d
    
    section 面试准备
    简历优化        :2024-06-01, 15d
    模拟面试        :2024-06-10, 20d
```

---

## 二、分阶段学习计划

### 2.1 第一阶段：基础技能（4-6周）

#### Week 1-2: Python 数据分析基础

**学习目标：**
- 掌握 Python 基础语法
- 熟悉 Pandas 数据处理
- 了解 NumPy 数组操作

**学习资源：**
- 《Python数据分析》- Wes McKinney
- Pandas 官方文档
- NumPy 快速入门教程

**实践任务：**
```python
# 任务1：股票数据基础分析
import pandas as pd
import numpy as np

# 1. 读取CSV数据
df = pd.read_csv('data/sample_stock.csv')

# 2. 基础统计分析
print(df.describe())
print(df.info())

# 3. 数据清洗
df = df.dropna()  # 删除空值
df['return'] = df['close'].pct_change()  # 计算收益率

# 4. 简单可视化
import matplotlib.pyplot as plt
df['close'].plot()
plt.title('Stock Price Trend')
plt.show()
```

**考核标准：**
- [ ] 能够独立完成数据读取、清洗、分析
- [ ] 理解 DataFrame 基本操作
- [ ] 能够绘制基础图表

#### Week 3-4: SQL 数据分析

**学习目标：**
- 掌握 SQL 基础语法
- 理解窗口函数
- 学会复杂查询优化

**学习资源：**
- 《SQL必知必会》
- LeetCode Database 题库
- 牛客网 SQL 练习

**实践任务：**
```sql
-- 任务1：股票数据分析查询
-- 1. 计算每只股票的月度收益率
SELECT 
    code,
    DATE_TRUNC('month', trade_date) as month,
    (MAX(close) - MIN(open)) / MIN(open) as monthly_return
FROM stock_daily_price
GROUP BY code, DATE_TRUNC('month', trade_date)
ORDER BY code, month;

-- 2. 计算移动平均线
SELECT 
    code,
    trade_date,
    close,
    AVG(close) OVER (
        PARTITION BY code 
        ORDER BY trade_date 
        ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
    ) as ma5
FROM stock_daily_price;

-- 3. 找出涨幅最大的股票
SELECT 
    code,
    trade_date,
    close,
    pct_chg
FROM stock_daily_price
WHERE trade_date = '2024-01-15'
ORDER BY pct_chg DESC
LIMIT 10;
```

**考核标准：**
- [ ] 能够编写复杂 SQL 查询
- [ ] 理解窗口函数的使用场景
- [ ] 掌握查询优化技巧

#### Week 5-6: 数据可视化基础

**学习目标：**
- 掌握 Matplotlib/Seaborn
- 学习 Tableau 基础
- 理解数据可视化原则

**学习资源：**
- 《用数据讲故事》
- Tableau 官方教程
- 数据可视化最佳实践

**实践任务：**
```python
# 任务1：股票数据可视化
import matplotlib.pyplot as plt
import seaborn as sns

# 1. 价格趋势图
plt.figure(figsize=(12, 6))
plt.plot(df['trade_date'], df['close'])
plt.title('Stock Price Trend')
plt.xlabel('Date')
plt.ylabel('Price')
plt.xticks(rotation=45)
plt.show()

# 2. 收益率分布
plt.figure(figsize=(10, 6))
sns.histplot(df['return'].dropna(), bins=50, kde=True)
plt.title('Return Distribution')
plt.xlabel('Daily Return')
plt.ylabel('Frequency')
plt.show()

# 3. 相关性热力图
correlation_matrix = df[['open', 'high', 'low', 'close', 'volume']].corr()
plt.figure(figsize=(8, 6))
sns.heatmap(correlation_matrix, annot=True, cmap='coolwarm')
plt.title('Correlation Matrix')
plt.show()
```

**考核标准：**
- [ ] 能够创建多种类型的图表
- [ ] 理解可视化设计原则
- [ ] 能够使用 Tableau 创建基础看板

### 2.2 第二阶段：项目实战（6-8周）

#### Week 7-8: 数据采集与存储

**学习目标：**
- 掌握 API 数据获取
- 理解数据存储策略
- 学会异常处理

**核心知识点：**
- AKShare/baostock API 使用
- Parquet 文件格式
- 并发编程基础

**实践任务：**
```python
# 任务1：实现股票数据采集
import akshare as ak
import baostock as bs
import pandas as pd
from concurrent.futures import ThreadPoolExecutor

class StockDataCollector:
    def __init__(self):
        bs.login()
    
    def get_stock_list(self):
        """获取股票列表"""
        df = ak.stock_info_a_code_name()
        return df
    
    def get_daily_data(self, code, start_date, end_date):
        """获取单只股票日线数据"""
        rs = bs.query_history_k_data_plus(
            code, "date,code,open,high,low,close,volume,amount",
            start_date=start_date, end_date=end_date
        )
        data_list = []
        while (rs.error_code == '0') & rs.next():
            data_list.append(rs.get_row_data())
        df = pd.DataFrame(data_list, columns=rs.fields)
        return df
    
    def collect_batch(self, codes, start_date, end_date, max_workers=5):
        """批量采集数据"""
        results = []
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = {
                executor.submit(self.get_daily_data, code, start_date, end_date): code
                for code in codes
            }
            for future in futures:
                try:
                    df = future.result()
                    if not df.empty:
                        results.append(df)
                except Exception as e:
                    print(f"采集失败: {futures[future]} - {e}")
        
        return pd.concat(results, ignore_index=True) if results else pd.DataFrame()

# 使用示例
collector = StockDataCollector()
stock_list = collector.get_stock_list()
codes = stock_list['code'].tolist()[:10]  # 采集前10只股票
df = collector.collect_batch(codes, '2024-01-01', '2024-01-31')
print(f"采集完成，共 {len(df)} 条记录")
```

**考核标准：**
- [ ] 能够独立实现数据采集脚本
- [ ] 理解并发编程的优势
- [ ] 掌握异常处理机制

#### Week 9-10: 数据清洗与质量检查

**学习目标：**
- 掌握数据清洗技术
- 理解数据质量框架
- 学会编写检查规则

**核心知识点：**
- 数据类型转换
- 缺失值处理
- 异常值检测
- 重复数据处理

**实践任务：**
```python
# 任务1：数据质量检查框架
import pandas as pd
import numpy as np

class DataQualityChecker:
    def __init__(self, df):
        self.df = df
        self.results = []
    
    def check_completeness(self, columns, threshold=0.05):
        """完整性检查：空值率"""
        for col in columns:
            null_rate = self.df[col].isnull().mean()
            passed = null_rate <= threshold
            self.results.append({
                'check': 'completeness',
                'column': col,
                'null_rate': null_rate,
                'passed': passed,
                'threshold': threshold
            })
            if not passed:
                print(f"警告: {col} 空值率 {null_rate:.2%} 超过阈值 {threshold:.2%}")
    
    def check_uniqueness(self, columns):
        """唯一性检查：主键重复"""
        for col in columns:
            duplicates = self.df.duplicated(subset=[col]).sum()
            passed = duplicates == 0
            self.results.append({
                'check': 'uniqueness',
                'column': col,
                'duplicates': duplicates,
                'passed': passed
            })
            if not passed:
                print(f"警告: {col} 发现 {duplicates} 个重复值")
    
    def check_consistency(self, rules):
        """一致性检查：业务规则"""
        for rule_name, rule_func in rules.items():
            violations = rule_func(self.df)
            passed = len(violations) == 0
            self.results.append({
                'check': 'consistency',
                'rule': rule_name,
                'violations': len(violations),
                'passed': passed
            })
            if not passed:
                print(f"警告: {rule_name} 发现 {len(violations)} 个违规")
    
    def check_timeliness(self, date_col, max_lag_days=1):
        """及时性检查：数据延迟"""
        max_date = pd.to_datetime(self.df[date_col]).max()
        lag_days = (pd.Timestamp.now() - max_date).days
        passed = lag_days <= max_lag_days
        self.results.append({
            'check': 'timeliness',
            'column': date_col,
            'lag_days': lag_days,
            'passed': passed,
            'max_lag': max_lag_days
        })
        if not passed:
            print(f"警告: 数据滞后 {lag_days} 天，超过阈值 {max_lag_days} 天")
    
    def report(self):
        """生成检查报告"""
        df_report = pd.DataFrame(self.results)
        total = len(df_report)
        passed = df_report['passed'].sum()
        print(f"\n数据质量检查报告:")
        print(f"总计: {total} 项检查")
        print(f"通过: {passed} 项")
        print(f"失败: {total - passed} 项")
        return df_report

# 使用示例
checker = DataQualityChecker(df)
checker.check_completeness(['close', 'volume'], threshold=0.05)
checker.check_uniqueness(['code', 'trade_date'])
checker.check_consistency({
    'price_validity': lambda df: df[(df['high'] < df['close']) | (df['close'] < df['low'])]
})
checker.check_timeliness('trade_date', max_lag_days=1)
report = checker.report()
```

**考核标准：**
- [ ] 能够设计数据质量检查框架
- [ ] 掌握常见数据清洗技术
- [ ] 理解数据质量的四个维度

#### Week 11-12: 特征工程与机器学习

**学习目标：**
- 掌握特征工程方法
- 理解机器学习流程
- 学会模型评估

**核心知识点：**
- 技术指标计算
- 特征标准化
- 时间序列验证
- 模型选择

**实践任务：**
```python
# 任务1：特征工程实现
import pandas as pd
import numpy as np
from sklearn.preprocessing import StandardScaler
from sklearn.model_selection import TimeSeriesSplit
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import classification_report, roc_auc_score

class FeatureEngineer:
    def __init__(self):
        self.scaler = StandardScaler()
    
    def add_technical_indicators(self, df):
        """添加技术指标"""
        df = df.sort_values(['code', 'trade_date'])
        
        # 移动平均线
        for window in [5, 10, 20]:
            df[f'ma{window}'] = df.groupby('code')['close'].transform(
                lambda x: x.rolling(window, min_periods=1).mean()
            )
        
        # 布林带
        df['boll_mid'] = df.groupby('code')['close'].transform(
            lambda x: x.rolling(20, min_periods=1).mean()
        )
        df['boll_std'] = df.groupby('code')['close'].transform(
            lambda x: x.rolling(20, min_periods=1).std()
        )
        df['boll_upper'] = df['boll_mid'] + 2 * df['boll_std']
        df['boll_lower'] = df['boll_mid'] - 2 * df['boll_std']
        df['boll_position'] = (df['close'] - df['boll_lower']) / (df['boll_upper'] - df['boll_lower'])
        
        # RSI
        def calc_rsi(series, window=14):
            delta = series.diff()
            gain = delta.clip(lower=0).rolling(window).mean()
            loss = (-delta.clip(upper=0)).rolling(window).mean()
            rs = gain / loss
            return 100 - (100 / (1 + rs))
        
        df['rsi_14'] = df.groupby('code')['close'].transform(calc_rsi)
        
        # 动量因子
        for window in [5, 10, 20]:
            df[f'momentum_{window}d'] = df.groupby('code')['close'].transform(
                lambda x: x.pct_change(window)
            )
        
        return df
    
    def add_target_label(self, df, hold_days=5, threshold=0.03):
        """添加预测目标标签"""
        df = df.sort_values(['code', 'trade_date'])
        df['future_return'] = df.groupby('code')['close'].transform(
            lambda x: x.shift(-hold_days) / x - 1
        )
        df['label'] = (df['future_return'] > threshold).astype(int)
        return df
    
    def build_feature_matrix(self, df):
        """构建特征矩阵"""
        # 选择特征列
        feature_cols = [col for col in df.columns if col not in [
            'code', 'trade_date', 'future_return', 'label'
        ]]
        
        # 填充缺失值
        df[feature_cols] = df[feature_cols].fillna(method='ffill').fillna(0)
        
        # 标准化
        X = self.scaler.fit_transform(df[feature_cols])
        y = df['label'].values
        
        return X, y, feature_cols

# 任务2：模型训练与评估
def train_model(X, y):
    """训练模型"""
    # 时间序列交叉验证
    tscv = TimeSeriesSplit(n_splits=5)
    
    models = {
        'Random Forest': RandomForestClassifier(n_estimators=100, random_state=42),
    }
    
    results = {}
    for name, model in models.items():
        auc_scores = []
        for train_idx, test_idx in tscv.split(X):
            X_train, X_test = X[train_idx], X[test_idx]
            y_train, y_test = y[train_idx], y[test_idx]
            
            model.fit(X_train, y_train)
            y_pred = model.predict(X_test)
            y_prob = model.predict_proba(X_test)[:, 1]
            
            auc = roc_auc_score(y_test, y_prob)
            auc_scores.append(auc)
        
        results[name] = {
            'auc_mean': np.mean(auc_scores),
            'auc_std': np.std(auc_scores)
        }
    
    return results

# 使用示例
fe = FeatureEngineer()
df_features = fe.add_technical_indicators(df)
df_features = fe.add_target_label(df_features)
X, y, feature_names = fe.build_feature_matrix(df_features)

# 过滤掉标签为空的样本
valid_mask = ~np.isnan(y)
X_valid = X[valid_mask]
y_valid = y[valid_mask]

results = train_model(X_valid, y_valid)
print("模型训练结果:", results)
```

**考核标准：**
- [ ] 能够实现技术指标计算
- [ ] 理解时间序列交叉验证
- [ ] 掌握模型评估方法

### 2.3 第三阶段：综合应用（4-6周）

#### Week 13-14: 数据可视化与报告

**学习目标：**
- 掌握 Tableau 高级功能
- 学会设计数据看板
- 能够生成分析报告

**实践任务：**
```python
# 任务1：自动生成分析报告
import pandas as pd
from datetime import datetime

class ReportGenerator:
    def __init__(self, df):
        self.df = df
    
    def generate_market_overview(self, trade_date):
        """生成市场概览"""
        df_date = self.df[self.df['trade_date'] == trade_date]
        
        total_stocks = len(df_date)
        up_stocks = len(df_date[df_date['pct_chg'] > 0])
        down_stocks = len(df_date[df_date['pct_chg'] < 0])
        avg_return = df_date['pct_chg'].mean()
        
        overview = {
            'date': trade_date,
            'total_stocks': total_stocks,
            'up_stocks': up_stocks,
            'down_stocks': down_stocks,
            'avg_return': avg_return,
            'up_ratio': up_stocks / total_stocks if total_stocks > 0 else 0
        }
        return overview
    
    def generate_industry_analysis(self, trade_date):
        """生成行业分析"""
        df_date = self.df[self.df['trade_date'] == trade_date]
        
        industry_stats = df_date.groupby('industry').agg({
            'code': 'count',
            'pct_chg': ['mean', 'std'],
            'volume': 'sum'
        }).round(4)
        
        industry_stats.columns = ['stock_count', 'avg_return', 'return_std', 'total_volume']
        industry_stats = industry_stats.sort_values('avg_return', ascending=False)
        
        return industry_stats
    
    def generate_top_stocks(self, trade_date, n=10):
        """生成涨幅榜"""
        df_date = self.df[self.df['trade_date'] == trade_date]
        top_stocks = df_date.nlargest(n, 'pct_chg')[
            ['code', 'name', 'close', 'pct_chg', 'volume']
        ]
        return top_stocks
    
    def generate_markdown_report(self, trade_date):
        """生成 Markdown 报告"""
        overview = self.generate_market_overview(trade_date)
        industry = self.generate_industry_analysis(trade_date)
        top_stocks = self.generate_top_stocks(trade_date)
        
        lines = [
            f"# A股市场日报 {trade_date}",
            f"生成时间: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}",
            "",
            "## 市场概览",
            f"- 总计股票: {overview['total_stocks']} 只",
            f"- 上涨股票: {overview['up_stocks']} 只 ({overview['up_ratio']:.1%})",
            f"- 下跌股票: {overview['down_stocks']} 只",
            f"- 平均涨跌幅: {overview['avg_return']:+.2f}%",
            "",
            "## 行业表现",
            "| 行业 | 个股数量 | 平均涨跌幅 | 成交量 |",
            "|------|---------|-----------|--------|"
        ]
        
        for industry_name, row in industry.head(10).iterrows():
            lines.append(
                f"| {industry_name} | {row['stock_count']} | "
                f"{row['avg_return']:+.2f}% | {row['total_volume']:,} |"
            )
        
        lines.extend([
            "",
            "## 涨幅榜 Top 10",
            "| 代码 | 名称 | 收盘价 | 涨跌幅 | 成交量 |",
            "|------|------|--------|--------|--------|"
        ])
        
        for _, row in top_stocks.iterrows():
            lines.append(
                f"| {row['code']} | {row['name']} | {row['close']:.2f} | "
                f"{row['pct_chg']:+.2f}% | {row['volume']:,} |"
            )
        
        return "\n".join(lines)

# 使用示例
generator = ReportGenerator(df)
report = generator.generate_markdown_report('2024-01-15')
print(report)
```

**考核标准：**
- [ ] 能够使用 Tableau 创建交互式看板
- [ ] 掌握报告生成技巧
- [ ] 理解数据叙事原则

#### Week 15-16: 项目优化与部署

**学习目标：**
- 掌握 Docker 基础
- 理解 CI/CD 流程
- 学会性能优化

**实践任务：**
```dockerfile
# Dockerfile 示例
FROM python:3.11-slim

WORKDIR /app

# 安装依赖
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 复制代码
COPY src/ ./src/
COPY sql/ ./sql/
COPY config/ ./config/

# 设置环境变量
ENV PYTHONPATH=/app

# 启动命令
CMD ["python", "src/main.py", "--mode", "full"]
```

```yaml
# docker-compose.yml 示例
version: '3.8'

services:
  postgres:
    image: postgres:15
    environment:
      POSTGRES_DB: astock
      POSTGRES_USER: user
      POSTGRES_PASSWORD: password
    ports:
      - "5432:5432"
  
  jupyter:
    image: jupyter/pyspark-notebook
    ports:
      - "8888:8888"
    volumes:
      - ./notebooks:/home/jovyan/work
```

**考核标准：**
- [ ] 能够编写 Dockerfile
- [ ] 理解容器化部署
- [ ] 掌握基础的性能优化技巧

---

## 三、学习资源推荐

### 3.1 书籍推荐

| 类别 | 书籍名称 | 推荐理由 |
|------|---------|---------|
| Python | 《Python数据分析》 | Pandas 作者编写，权威实用 |
| SQL | 《SQL必知必会》 | SQL 入门经典，通俗易懂 |
| 机器学习 | 《机器学习实战》 | 实战导向，代码丰富 |
| 可视化 | 《用数据讲故事》 | 数据叙事的经典之作 |
| 金融 | 《量化交易之路》 | 了解量化投资基础知识 |

### 3.2 在线课程

| 平台 | 课程名称 | 链接 |
|------|---------|------|
| Coursera | Google Data Analytics Professional Certificate | https://coursera.org/professional-certificates/google-data-analytics |
| edX | Data Science for Business | https://www.edx.org/course/data-science-for-business |
| Udemy | Python for Data Science and Machine Learning Bootcamp | https://www.udemy.com/course/python-for-data-science-and-machine-learning-bootcamp/ |
| B站 | Python数据分析实战 | https://www.bilibili.com/video/BV1rT4y1Z7HJ |

### 3.3 实践平台

| 平台 | 特点 | 适合阶段 |
|------|------|---------|
| Kaggle | 真实数据集、竞赛 | 中高级 |
| 天池 | 阿里云数据竞赛 | 中高级 |
| 和鲸社区 | 国内数据科学社区 | 各阶段 |
| GitHub | 开源项目学习 | 各阶段 |

---

## 四、学习效果检验

### 4.1 阶段性测试

#### 基础阶段测试（第6周）

**测试内容：**
1. Python 基础编程（2小时）
2. SQL 查询编写（1小时）
3. 数据可视化（1小时）

**评分标准：**
- 90-100分：优秀，可以进入下一阶段
- 80-89分：良好，需要加强练习
- 60-79分：及格，需要重新学习
- 60分以下：不合格，建议重新开始

#### 进阶阶段测试（第12周）

**测试内容：**
1. 数据采集脚本编写（3小时）
2. 数据清洗与质量检查（2小时）
3. 特征工程实现（2小时）

**评分标准：**
- 90-100分：优秀，可以进入项目实战
- 80-89分：良好，需要加强练习
- 60-79分：及格，需要重新学习
- 60分以下：不合格，建议重新开始

#### 高级阶段测试（第16周）

**测试内容：**
1. 完整项目实现（8小时）
2. 模型训练与评估（4小时）
3. 可视化看板制作（4小时）

**评分标准：**
- 90-100分：优秀，具备求职能力
- 80-89分：良好，需要完善项目
- 60-79分：及格，需要继续学习
- 60分以下：不合格，建议延长学习时间

### 4.2 项目作品要求

完成学习后，你应该具备以下作品：

1. **完整的项目代码**
   - 数据采集脚本
   - 数据清洗代码
   - 机器学习模型
   - 可视化看板

2. **项目文档**
   - 项目 README
   - 技术文档
   - 学习笔记

3. **演示材料**
   - 项目演示视频（5分钟）
   - PPT 介绍材料
   - 面试问答准备

---

## 五、常见问题解答

### Q1: 零基础学习数据分析需要多长时间？

**A:** 根据我们的学习路径，零基础学员通常需要 4-6 个月的系统学习才能达到求职水平。建议每天投入 2-3 小时，周末可以适当增加时间。

### Q2: 数学基础不好能学会吗？

**A:** 数据分析对数学要求并不高，主要需要：
- 初中数学：百分比、平均值等基础概念
- 高中数学：函数、统计基础
- 大学数学：线性代数、概率统计（了解即可）

项目中使用的都是现成的库，不需要自己推导公式。

### Q3: 如何平衡学习和工作？

**A:** 建议采用以下策略：
- 工作日：每天 2 小时（晚上 19:00-21:00）
- 周末：每天 4-6 小时
- 利用碎片时间：通勤、午休时看文档
- 制定周计划，严格执行

### Q4: 学完后如何找工作？

**A:** 按照以下步骤：
1. **完善简历**：突出项目经验，量化成果
2. **准备作品集**：GitHub 项目、演示视频
3. **模拟面试**：准备常见问题，练习表达
4. **投递简历**：从中小公司开始，积累经验
5. **持续学习**：保持学习状态，跟进新技术

### Q5: 如何判断自己是否适合数据分析？

**A:** 适合数据分析的人通常具备：
- 对数字敏感，喜欢从数据中发现规律
- 有好奇心，喜欢探究问题背后的原因
- 逻辑思维清晰，善于结构化思考
- 有耐心，能够处理大量重复性工作
- 学习能力强，愿意持续学习新技能

---

## 六、学习进度跟踪表

| 周数 | 学习内容 | 完成状态 | 遇到的问题 | 解决方案 | 自评分数 |
|------|---------|---------|-----------|---------|---------|
| 1-2 | Python基础 | □ | | | |
| 3-4 | SQL基础 | □ | | | |
| 5-6 | 数据可视化 | □ | | | |
| 7-8 | 数据采集 | □ | | | |
| 9-10 | 数据清洗 | □ | | | |
| 11-12 | 机器学习 | □ | | | |
| 13-14 | 可视化看板 | □ | | | |
| 15-16 | 项目部署 | □ | | | |

**使用说明：**
- 每周填写一次
- 遇到问题及时记录
- 寻找解决方案
- 定期回顾总结

---

## 七、总结

通过这个系统的学习路径，你将：

1. **掌握核心技能**：Python、SQL、机器学习、可视化
2. **积累项目经验**：完整的数据分析项目实战
3. **建立作品集**：可用于求职的作品和文档
4. **提升竞争力**：系统化的学习经历和技能认证

**关键成功因素：**
- **坚持学习**：每天保持学习时间
- **动手实践**：理论学习结合实际操作
- **及时总结**：定期回顾学习成果
- **寻求帮助**：遇到问题及时请教

记住：数据分析是一个实践性很强的领域，只有通过不断的练习和项目实践，才能真正掌握这些技能。祝你学习顺利，早日找到理想的数据分析工作！