# A股智能数据分析平台 - 详细项目实施计划

> 本文档提供详细的项目实施步骤和时间安排，帮助你系统性地完成项目学习和开发。

---

## 一、项目实施总览

### 1.1 项目目标

通过完成 A股智能数据分析平台项目，掌握数据分析岗位所需的核心技能，包括：
- 数据采集与处理
- 数据仓库建模
- 机器学习建模
- 数据可视化
- 工程化部署

### 1.2 实施周期

**总周期：16周（4个月）**
- **基础阶段：** 6周（第1-6周）
- **进阶阶段：** 6周（第7-12周）
- **高级阶段：** 4周（第13-16周）

### 1.3 里程碑规划

| 里程碑 | 时间节点 | 交付物 | 验收标准 |
|--------|---------|--------|---------|
| **M1: 环境搭建完成** | 第2周末 | 可运行的开发环境 | 能够成功运行项目代码 |
| **M2: 数据采集实现** | 第6周末 | 数据采集脚本 | 能够获取股票数据并存储 |
| **M3: 数据处理完成** | 第10周末 | 数据清洗代码 | 数据质量检查通过 |
| **M4: 机器学习模型** | 第14周末 | 训练好的模型 | 模型评估指标达标 |
| **M5: 可视化看板** | 第16周末 | Tableau看板 | 交互式数据产品 |

---

## 二、详细实施计划

### 2.1 第一阶段：基础技能（第1-6周）

#### Week 1-2: Python 数据分析基础

**学习目标：**
- 掌握 Python 基础语法和数据结构
- 熟悉 Pandas 数据处理
- 了解 NumPy 数组操作

**每日学习计划（2小时/天）：**

| 时间 | 学习内容 | 实践任务 |
|------|---------|---------|
| Day 1 | Python 基础语法 | 完成 Python 基础练习题 |
| Day 2 | 数据结构（列表、字典、集合） | 实现股票数据结构操作 |
| Day 3 | 函数和模块 | 编写数据处理函数 |
| Day 4 | Pandas 基础 | 读取 CSV，基础数据操作 |
| Day 5 | Pandas 数据清洗 | 处理缺失值、重复值 |
| Day 6 | NumPy 数组操作 | 数组计算和统计 |
| Day 7 | 综合练习 | 股票数据分析小项目 |
| Day 8 | Matplotlib 基础 | 绘制股票价格图表 |
| Day 9 | Seaborn 进阶 | 绘制统计图表 |
| Day 10 | 项目实践 | 完成 Week 1-2 项目 |

**Week 1-2 项目：股票数据基础分析**
```python
# 任务要求：
# 1. 读取股票数据 CSV 文件
# 2. 进行基础数据清洗
# 3. 计算基本统计指标
# 4. 绘制价格趋势图和收益率分布图
# 5. 生成分析报告

import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import seaborn as sns

# 1. 数据读取和清洗
df = pd.read_csv('data/stock_data.csv')
df = df.dropna()
df['return'] = df['close'].pct_change()

# 2. 统计分析
print(df.describe())
print(f"平均收益率: {df['return'].mean():.4f}")
print(f"波动率: {df['return'].std():.4f}")

# 3. 可视化
plt.figure(figsize=(12, 6))
plt.plot(df['date'], df['close'])
plt.title('股票价格趋势')
plt.show()

# 4. 生成报告
with open('week1_report.md', 'w') as f:
    f.write("# 股票数据分析报告\n")
    f.write(f"## 基础统计\n")
    f.write(f"- 平均收益率: {df['return'].mean():.4f}\n")
    f.write(f"- 波动率: {df['return'].std():.4f}\n")
```

**验收标准：**
- [ ] 能够独立完成数据读取、清洗、分析
- [ ] 理解 DataFrame 基本操作
- [ ] 能够绘制基础图表
- [ ] 生成完整的分析报告

#### Week 3-4: SQL 数据分析

**学习目标：**
- 掌握 SQL 基础语法
- 理解窗口函数
- 学会复杂查询优化

**每日学习计划（2小时/天）：**

| 时间 | 学习内容 | 实践任务 |
|------|---------|---------|
| Day 11 | SQL 基础语法 | SELECT、WHERE、GROUP BY |
| Day 12 | JOIN 操作 | 内连接、左连接、右连接 |
| Day 13 | 子查询和 CTE | 嵌套查询、WITH 语句 |
| Day 14 | 窗口函数基础 | ROW_NUMBER、RANK |
| Day 15 | 窗口函数进阶 | SUM、AVG 窗口计算 |
| Day 16 | 时间函数 | 日期处理、时间间隔 |
| Day 17 | 复杂查询优化 | 查询性能分析 |
| Day 18 | 数据库设计 | 表结构设计、索引 |
| Day 19 | PostgreSQL 特性 | JSON、数组、全文搜索 |
| Day 20 | 项目实践 | 完成 Week 3-4 项目 |

**Week 3-4 项目：股票数据分析查询**
```sql
-- 任务要求：
-- 1. 创建股票数据表
-- 2. 插入测试数据
-- 3. 编写复杂查询
-- 4. 优化查询性能

-- 1. 创建表
CREATE TABLE stock_daily_price (
    id SERIAL PRIMARY KEY,
    code VARCHAR(10) NOT NULL,
    trade_date DATE NOT NULL,
    open_price DECIMAL(10,2),
    high_price DECIMAL(10,2),
    low_price DECIMAL(10,2),
    close_price DECIMAL(10,2),
    volume BIGINT,
    amount DECIMAL(15,2),
    pct_chg DECIMAL(5,2),
    UNIQUE(code, trade_date)
);

-- 2. 计算移动平均线
SELECT 
    code,
    trade_date,
    close_price,
    AVG(close_price) OVER (
        PARTITION BY code 
        ORDER BY trade_date 
        ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
    ) as ma5,
    AVG(close_price) OVER (
        PARTITION BY code 
        ORDER BY trade_date 
        ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
    ) as ma20
FROM stock_daily_price
WHERE trade_date >= '2024-01-01'
ORDER BY code, trade_date;

-- 3. 找出涨幅最大的股票
WITH daily_rank AS (
    SELECT 
        code,
        trade_date,
        close_price,
        pct_chg,
        RANK() OVER (PARTITION BY trade_date ORDER BY pct_chg DESC) as rank
    FROM stock_daily_price
    WHERE trade_date = '2024-01-15'
)
SELECT code, trade_date, close_price, pct_chg
FROM daily_rank
WHERE rank <= 10;

-- 4. 计算月度收益率
SELECT 
    code,
    DATE_TRUNC('month', trade_date) as month,
    (MAX(close_price) - MIN(open_price)) / MIN(open_price) as monthly_return
FROM stock_daily_price
WHERE trade_date >= '2024-01-01'
GROUP BY code, DATE_TRUNC('month', trade_date)
ORDER BY code, month;
```

**验收标准：**
- [ ] 能够编写复杂 SQL 查询
- [ ] 理解窗口函数的使用场景
- [ ] 掌握查询优化技巧
- [ ] 能够设计合理的数据库结构

#### Week 5-6: 数据可视化基础

**学习目标：**
- 掌握 Matplotlib/Seaborn
- 学习 Tableau 基础
- 理解数据可视化原则

**每日学习计划（2小时/天）：**

| 时间 | 学习内容 | 实践任务 |
|------|---------|---------|
| Day 21 | Matplotlib 基础 | 折线图、柱状图、散点图 |
| Day 22 | Matplotlib 进阶 | 子图、样式、注释 |
| Day 23 | Seaborn 基础 | 统计图表、主题设置 |
| Day 24 | Seaborn 进阶 | 分面图、热力图 |
| Day 25 | Tableau 基础 | 连接数据源、创建工作表 |
| Day 26 | Tableau 进阶 | 计算字段、参数 |
| Day 27 | Tableau 交互 | 筛选器、动作 |
| Day 28 | 可视化设计原则 | 颜色、布局、叙事 |
| Day 29 | 项目实践 | 创建股票分析看板 |
| Day 30 | 项目完善 | 优化看板和报告 |

**Week 5-6 项目：股票数据可视化看板**
```python
# 任务要求：
# 1. 使用 Matplotlib/Seaborn 创建多个图表
# 2. 使用 Tableau 创建交互式看板
# 3. 生成可视化报告

import matplotlib.pyplot as plt
import seaborn as sns
import pandas as pd

# 1. 价格趋势图
plt.figure(figsize=(12, 6))
plt.plot(df['trade_date'], df['close_price'])
plt.title('股票价格趋势')
plt.xlabel('日期')
plt.ylabel('收盘价')
plt.xticks(rotation=45)
plt.tight_layout()
plt.savefig('price_trend.png')

# 2. 收益率分布
plt.figure(figsize=(10, 6))
sns.histplot(df['return'].dropna(), bins=50, kde=True)
plt.title('收益率分布')
plt.xlabel('日收益率')
plt.ylabel('频次')
plt.savefig('return_distribution.png')

# 3. 相关性热力图
correlation_matrix = df[['open_price', 'high_price', 'low_price', 'close_price', 'volume']].corr()
plt.figure(figsize=(8, 6))
sns.heatmap(correlation_matrix, annot=True, cmap='coolwarm', center=0)
plt.title('价格相关性热力图')
plt.savefig('correlation_heatmap.png')

# 4. 绘制技术指标
df['ma5'] = df['close_price'].rolling(5).mean()
df['ma20'] = df['close_price'].rolling(20).mean()

plt.figure(figsize=(12, 8))
plt.subplot(2, 1, 1)
plt.plot(df['trade_date'], df['close_price'], label='收盘价')
plt.plot(df['trade_date'], df['ma5'], label='MA5')
plt.plot(df['trade_date'], df['ma20'], label='MA20')
plt.title('价格和移动平均线')
plt.legend()
plt.xticks(rotation=45)

plt.subplot(2, 1, 2)
plt.bar(df['trade_date'], df['volume'])
plt.title('成交量')
plt.xticks(rotation=45)
plt.tight_layout()
plt.savefig('technical_indicators.png')
```

**验收标准：**
- [ ] 能够创建多种类型的图表
- [ ] 理解可视化设计原则
- [ ] 能够使用 Tableau 创建基础看板
- [ ] 生成完整的可视化报告

### 2.2 第二阶段：项目实战（第7-12周）

#### Week 7-8: 数据采集与存储

**学习目标：**
- 掌握 API 数据获取
- 理解数据存储策略
- 学会异常处理

**核心知识点：**
- AKShare/baostock API 使用
- Parquet 文件格式
- 并发编程基础

**每日学习计划（3小时/天）：**

| 时间 | 学习内容 | 实践任务 |
|------|---------|---------|
| Day 31 | AKShare API 介绍 | 安装和基础使用 |
| Day 32 | AKShare 股票数据 | 获取股票列表和行情 |
| Day 33 | baostock API 介绍 | 安装和基础使用 |
| Day 34 | baostock 历史数据 | 获取历史复权数据 |
| Day 35 | 并发编程基础 | ThreadPoolExecutor |
| Day 36 | 异常处理机制 | 重试和错误处理 |
| Day 37 | Parquet 文件格式 | 读写和分区 |
| Day 38 | 数据存储策略 | 分区和压缩 |
| Day 39 | 项目实践 | 实现数据采集脚本 |
| Day 40 | 项目优化 | 性能优化和错误处理 |

**Week 7-8 项目：股票数据采集系统**
```python
# 任务要求：
# 1. 实现股票数据采集器
# 2. 支持批量采集
# 3. 数据存储到 Parquet 文件
# 4. 异常处理和日志记录

import akshare as ak
import baostock as bs
import pandas as pd
import numpy as np
from concurrent.futures import ThreadPoolExecutor, as_completed
import logging
import os
from pathlib import Path
from datetime import datetime

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class StockDataCollector:
    def __init__(self):
        """初始化数据采集器"""
        # 登录 baostock
        login_result = bs.login()
        if login_result.error_code != '0':
            logger.error(f"baostock 登录失败: {login_result.error_msg}")
            raise Exception("baostock 登录失败")
        
        logger.info("数据采集器初始化完成")
    
    def get_stock_list(self):
        """获取股票列表"""
        try:
            df = ak.stock_info_a_code_name()
            logger.info(f"获取股票列表成功，共 {len(df)} 只股票")
            return df
        except Exception as e:
            logger.error(f"获取股票列表失败: {e}")
            return pd.DataFrame()
    
    def get_daily_data(self, code, start_date, end_date):
        """获取单只股票日线数据"""
        try:
            # 使用 baostock 获取数据
            rs = bs.query_history_k_data_plus(
                code, 
                "date,code,open,high,low,close,volume,amount,adjustflag",
                start_date=start_date, 
                end_date=end_date,
                frequency="d", 
                adjustflag="3"  # 复权类型：3-不复权
            )
            
            if rs.error_code != '0':
                logger.warning(f"{code} 数据获取失败: {rs.error_msg}")
                return pd.DataFrame()
            
            data_list = []
            while (rs.error_code == '0') & rs.next():
                data_list.append(rs.get_row_data())
            
            if not data_list:
                logger.warning(f"{code} 无数据")
                return pd.DataFrame()
            
            df = pd.DataFrame(data_list, columns=rs.fields)
            
            # 数据清洗
            df = df.dropna()
            if df.empty:
                return df
            
            # 类型转换
            numeric_columns = ['open', 'high', 'low', 'close', 'volume', 'amount']
            for col in numeric_columns:
                df[col] = pd.to_numeric(df[col], errors='coerce')
            
            df['date'] = pd.to_datetime(df['date'])
            df = df.sort_values('date')
            
            logger.info(f"{code} 数据获取成功，共 {len(df)} 条记录")
            return df
            
        except Exception as e:
            logger.error(f"{code} 数据获取异常: {e}")
            return pd.DataFrame()
    
    def collect_batch(self, codes, start_date, end_date, max_workers=5):
        """批量采集数据"""
        logger.info(f"开始批量采集，共 {len(codes)} 只股票")
        
        results = []
        failed_codes = []
        
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            # 提交任务
            futures = {
                executor.submit(self.get_daily_data, code, start_date, end_date): code
                for code in codes
            }
            
            # 收集结果
            for future in as_completed(futures):
                code = futures[future]
                try:
                    df = future.result()
                    if not df.empty:
                        results.append(df)
                    else:
                        failed_codes.append(code)
                except Exception as e:
                    logger.error(f"{code} 采集异常: {e}")
                    failed_codes.append(code)
        
        # 合并结果
        if results:
            final_df = pd.concat(results, ignore_index=True)
            logger.info(f"批量采集完成，成功 {len(results)} 只，失败 {len(failed_codes)} 只")
            return final_df
        else:
            logger.warning("批量采集失败，无数据返回")
            return pd.DataFrame()
    
    def save_to_parquet(self, df, layer, table, partition_date):
        """保存数据到 Parquet 文件"""
        if df.empty:
            logger.warning(f"数据为空，跳过保存")
            return
        
        # 创建目录
        base_path = Path("data") / layer / table
        partition_path = base_path / f"dt={partition_date}"
        partition_path.mkdir(parents=True, exist_ok=True)
        
        # 保存文件
        file_path = partition_path / "part-00000.parquet"
        df.to_parquet(file_path, index=False)
        
        logger.info(f"数据保存成功: {file_path}，共 {len(df)} 行")
    
    def collect_all(self, start_date, end_date, max_workers=5):
        """采集所有股票数据"""
        # 获取股票列表
        stock_list = self.get_stock_list()
        if stock_list.empty:
            logger.error("无法获取股票列表，采集终止")
            return
        
        # 采集数据
        codes = stock_list['code'].tolist()
        logger.info(f"开始采集 {len(codes)} 只股票数据")
        
        df = self.collect_batch(codes, start_date, end_date, max_workers)
        
        if not df.empty:
            # 保存到 ODS 层
            for date in df['date'].dt.strftime('%Y-%m-%d').unique():
                df_date = df[df['date'].dt.strftime('%Y-%m-%d') == date]
                self.save_to_parquet(df_date, "ods", "daily_price", date)
        
        # 登出 baostock
        bs.logout()
        logger.info("数据采集完成")

# 使用示例
if __name__ == "__main__":
    collector = StockDataCollector()
    collector.collect_all("2024-01-01", "2024-01-31", max_workers=10)
```

**验收标准：**
- [ ] 能够独立实现数据采集脚本
- [ ] 理解并发编程的优势
- [ ] 掌握异常处理机制
- [ ] 数据能够正确存储到 Parquet 文件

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

**每日学习计划（3小时/天）：**

| 时间 | 学习内容 | 实践任务 |
|------|---------|---------|
| Day 41 | 数据质量概述 | 四维检查框架 |
| Day 42 | 完整性检查 | 空值率、字段完整性 |
| Day 43 | 唯一性检查 | 主键重复、唯一约束 |
| Day 44 | 一致性检查 | 业务规则、逻辑校验 |
| Day 45 | 及时性检查 | 数据延迟、更新频率 |
| Day 46 | PySpark 基础 | DataFrame 操作 |
| Day 47 | PySpark 清洗 | 类型转换、去重 |
| Day 48 | SQL 清洗 | 窗口函数、聚合 |
| Day 49 | 项目实践 | 实现数据清洗脚本 |
| Day 50 | 项目优化 | 性能优化和自动化 |

**Week 9-10 项目：数据清洗与质量检查系统**
```python
# 任务要求：
# 1. 实现数据质量检查框架
# 2. 实现数据清洗脚本
# 3. 生成质量检查报告
# 4. 自动化清洗流程

import pandas as pd
import numpy as np
from datetime import datetime
import logging

logger = logging.getLogger(__name__)

class DataQualityChecker:
    """数据质量检查器"""
    
    def __init__(self, df):
        self.df = df
        self.results = []
    
    def check_completeness(self, columns, threshold=0.05):
        """完整性检查：空值率"""
        logger.info("开始完整性检查")
        
        for col in columns:
            if col not in self.df.columns:
                logger.warning(f"列 {col} 不存在")
                continue
            
            null_count = self.df[col].isnull().sum()
            total_count = len(self.df)
            null_rate = null_count / total_count if total_count > 0 else 0
            
            passed = null_rate <= threshold
            self.results.append({
                'check_type': 'completeness',
                'column': col,
                'null_count': null_count,
                'total_count': total_count,
                'null_rate': null_rate,
                'threshold': threshold,
                'passed': passed,
                'message': f"空值率 {null_rate:.2%} {'通过' if passed else '不通过'} 阈值 {threshold:.2%}"
            })
            
            if not passed:
                logger.warning(f"列 {col} 空值率 {null_rate:.2%} 超过阈值 {threshold:.2%}")
    
    def check_uniqueness(self, columns):
        """唯一性检查：主键重复"""
        logger.info("开始唯一性检查")
        
        for col in columns:
            if col not in self.df.columns:
                logger.warning(f"列 {col} 不存在")
                continue
            
            total_count = len(self.df)
            unique_count = self.df[col].nunique()
            duplicate_count = total_count - unique_count
            
            passed = duplicate_count == 0
            self.results.append({
                'check_type': 'uniqueness',
                'column': col,
                'total_count': total_count,
                'unique_count': unique_count,
                'duplicate_count': duplicate_count,
                'passed': passed,
                'message': f"重复值 {duplicate_count} {'通过' if passed else '不通过'}"
            })
            
            if not passed:
                logger.warning(f"列 {col} 发现 {duplicate_count} 个重复值")
    
    def check_consistency(self, rules):
        """一致性检查：业务规则"""
        logger.info("开始一致性检查")
        
        for rule_name, rule_func in rules.items():
            try:
                violations = rule_func(self.df)
                violation_count = len(violations) if isinstance(violations, (list, pd.DataFrame)) else 0
                total_count = len(self.df)
                
                passed = violation_count == 0
                self.results.append({
                    'check_type': 'consistency',
                    'rule_name': rule_name,
                    'violation_count': violation_count,
                    'total_count': total_count,
                    'passed': passed,
                    'message': f"违规 {violation_count} 条 {'通过' if passed else '不通过'}"
                })
                
                if not passed:
                    logger.warning(f"规则 {rule_name} 发现 {violation_count} 个违规")
                    
            except Exception as e:
                logger.error(f"规则 {rule_name} 检查异常: {e}")
                self.results.append({
                    'check_type': 'consistency',
                    'rule_name': rule_name,
                    'violation_count': 0,
                    'total_count': 0,
                    'passed': False,
                    'message': f"检查异常: {str(e)}"
                })
    
    def check_timeliness(self, date_col, max_lag_days=1):
        """及时性检查：数据延迟"""
        logger.info("开始及时性检查")
        
        if date_col not in self.df.columns:
            logger.warning(f"日期列 {date_col} 不存在")
            return
        
        try:
            # 转换为日期类型
            df_dates = pd.to_datetime(self.df[date_col], errors='coerce')
            max_date = df_dates.max()
            
            if pd.isna(max_date):
                logger.warning("无法获取最大日期")
                return
            
            current_date = datetime.now()
            lag_days = (current_date - max_date).days
            
            passed = lag_days <= max_lag_days
            self.results.append({
                'check_type': 'timeliness',
                'column': date_col,
                'max_date': max_date.strftime('%Y-%m-%d'),
                'current_date': current_date.strftime('%Y-%m-%d'),
                'lag_days': lag_days,
                'max_lag_days': max_lag_days,
                'passed': passed,
                'message': f"数据延迟 {lag_days} 天 {'通过' if passed else '不通过'} 最大允许 {max_lag_days} 天"
            })
            
            if not passed:
                logger.warning(f"数据延迟 {lag_days} 天，超过阈值 {max_lag_days} 天")
                
        except Exception as e:
            logger.error(f"及时性检查异常: {e}")
            self.results.append({
                'check_type': 'timeliness',
                'column': date_col,
                'max_date': None,
                'current_date': None,
                'lag_days': None,
                'max_lag_days': max_lag_days,
                'passed': False,
                'message': f"检查异常: {str(e)}"
            })
    
    def report(self):
        """生成检查报告"""
        if not self.results:
            logger.warning("无检查结果")
            return pd.DataFrame()
        
        df_report = pd.DataFrame(self.results)
        
        # 统计
        total_checks = len(df_report)
        passed_checks = df_report['passed'].sum()
        failed_checks = total_checks - passed_checks
        
        logger.info(f"\n=== 数据质量检查报告 ===")
        logger.info(f"总计检查: {total_checks} 项")
        logger.info(f"通过: {passed_checks} 项")
        logger.info(f"失败: {failed_checks} 项")
        logger.info(f"通过率: {passed_checks/total_checks*100:.1f}%")
        
        # 详细结果
        for _, row in df_report.iterrows():
            status = "✓" if row['passed'] else "✗"
            logger.info(f"{status} {row['check_type']}: {row['message']}")
        
        return df_report

# 使用示例
if __name__ == "__main__":
    # 模拟数据
    data = {
        'code': ['000001', '000002', '000001', '000003'],
        'trade_date': ['2024-01-15', '2024-01-15', '2024-01-15', '2024-01-14'],
        'close': [10.5, 11.2, 10.5, 9.8],
        'volume': [1000000, 2000000, 1000000, 1500000],
        'high': [10.8, 11.5, 10.8, 10.0],
        'low': [10.2, 11.0, 10.2, 9.5]
    }
    df = pd.DataFrame(data)
    
    # 数据质量检查
    checker = DataQualityChecker(df)
    
    # 完整性检查
    checker.check_completeness(['close', 'volume', 'high', 'low'])
    
    # 唯一性检查
    checker.check_uniqueness(['code', 'trade_date'])
    
    # 一致性检查
    def price_validity_rule(df):
        return df[(df['high'] < df['close']) | (df['close'] < df['low'])]
    
    checker.check_consistency({
        'price_validity': price_validity_rule
    })
    
    # 及时性检查
    checker.check_timeliness('trade_date', max_lag_days=1)
    
    # 生成报告
    report = checker.report()
```

**验收标准：**
- [ ] 能够设计数据质量检查框架
- [ ] 掌握常见数据清洗技术
- [ ] 理解数据质量的四个维度
- [ ] 能够生成详细的质量报告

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

**每日学习计划（4小时/天）：**

| 时间 | 学习内容 | 实践任务 |
|------|---------|---------|
| Day 51 | 机器学习基础 | 监督学习、无监督学习 |
| Day 52 | 特征工程基础 | 特征选择、特征构造 |
| Day 53 | 技术指标计算 | MA、MACD、RSI、布林带 |
| Day 54 | 特征标准化 | StandardScaler、MinMaxScaler |
| Day 55 | 时间序列分割 | TimeSeriesSplit |
| Day 56 | 模型选择 | 交叉验证、网格搜索 |
| Day 57 | 模型评估 | AUC、F1、精确率、召回率 |
| Day 58 | 过拟合处理 | 正则化、早停、集成学习 |
| Day 59 | 项目实践 | 实现选股模型 |
| Day 60 | 项目优化 | 模型调优和性能提升 |

**Week 11-12 项目：股票涨跌预测模型**
```python
# 任务要求：
# 1. 实现特征工程
# 2. 训练多个机器学习模型
# 3. 进行时间序列交叉验证
# 4. 评估模型性能
# 5. 生成模型报告

import pandas as pd
import numpy as np
from sklearn.preprocessing import StandardScaler
from sklearn.model_selection import TimeSeriesSplit
from sklearn.ensemble import RandomForestClassifier, GradientBoostingClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import classification_report, roc_auc_score, precision_score, recall_score, f1_score
from sklearn.model_selection import GridSearchCV
import joblib
import matplotlib.pyplot as plt
import seaborn as sns

class FeatureEngineer:
    """特征工程类"""
    
    def __init__(self):
        self.scaler = StandardScaler()
        self.feature_names_ = []
    
    def add_technical_indicators(self, df):
        """添加技术指标"""
        df = df.sort_values(['code', 'trade_date'])
        
        # 移动平均线
        for window in [5, 10, 20, 60]:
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
            rs = gain / loss.replace(0, np.nan)
            return 100 - (100 / (1 + rs))
        
        df['rsi_14'] = df.groupby('code')['close'].transform(calc_rsi)
        
        # MACD
        exp1 = df.groupby('code')['close'].transform(lambda x: x.ewm(span=12).mean())
        exp2 = df.groupby('code')['close'].transform(lambda x: x.ewm(span=26).mean())
        df['macd'] = exp1 - exp2
        df['macd_signal'] = df['macd'].groupby(df['code']).transform(lambda x: x.ewm(span=9).mean())
        df['macd_histogram'] = df['macd'] - df['macd_signal']
        
        # 动量因子
        for window in [5, 10, 20]:
            df[f'momentum_{window}d'] = df.groupby('code')['close'].transform(
                lambda x: x.pct_change(window)
            )
        
        # 波动率
        df['volatility_20d'] = df.groupby('code')['close'].transform(
            lambda x: x.pct_change().rolling(20).std()
        )
        
        return df
    
    def add_fundamental_factors(self, df):
        """添加基本面因子（模拟数据）"""
        # 这里可以添加真实的财务数据
        np.random.seed(42)
        df['pe_ttm'] = np.random.uniform(10, 50, len(df))
        df['pb'] = np.random.uniform(1, 5, len(df))
        df['roe'] = np.random.uniform(5, 25, len(df))
        df['gross_profit_margin'] = np.random.uniform(20, 60, len(df))
        df['revenue_growth'] = np.random.uniform(-0.2, 0.5, len(df))
        df['net_profit_growth'] = np.random.uniform(-0.3, 0.6, len(df))
        
        return df
    
    def add_target_label(self, df, hold_days=5, threshold=0.03):
        """添加预测目标标签"""
        df = df.sort_values(['code', 'trade_date'])
        
        # 计算未来收益率
        df['future_return'] = df.groupby('code')['close'].transform(
            lambda x: x.shift(-hold_days) / x - 1
        )
        
        # 创建标签
        df['label'] = (df['future_return'] > threshold).astype(int)
        
        return df
    
    def build_feature_matrix(self, df):
        """构建特征矩阵"""
        # 选择特征列
        tech_features = [col for col in df.columns if col.startswith(('ma', 'boll', 'rsi', 'macd', 'momentum', 'volatility'))]
        fundamental_features = ['pe_ttm', 'pb', 'roe', 'gross_profit_margin', 'revenue_growth', 'net_profit_growth']
        
        feature_cols = tech_features + fundamental_features
        
        # 过滤有效数据
        valid_data = df.dropna(subset=feature_cols + ['label'])
        
        if valid_data.empty:
            raise ValueError("没有有效的训练数据")
        
        # 构建特征矩阵
        X = valid_data[feature_cols].values
        y = valid_data['label'].values
        
        # 标准化
        X_scaled = self.scaler.fit_transform(X)
        
        self.feature_names_ = feature_cols
        
        return X_scaled, y, feature_cols, valid_data

class AStockModelTrainer:
    """A股模型训练器"""
    
    def __init__(self, n_splits=5):
        self.n_splits = n_splits
        self.tscv = TimeSeriesSplit(n_splits=n_splits)
        self.models = {
            'logistic_regression': LogisticRegression(
                C=0.1, max_iter=1000, class_weight='balanced', random_state=42
            ),
            'random_forest': RandomForestClassifier(
                n_estimators=200, max_depth=8, min_samples_leaf=50,
                class_weight='balanced', random_state=42, n_jobs=-1
            ),
            'gradient_boosting': GradientBoostingClassifier(
                n_estimators=200, max_depth=4, learning_rate=0.05,
                subsample=0.8, random_state=42
            )
        }
        self.results = {}
        self.best_model = None
        self.best_model_name = None
    
    def walk_forward_validation(self, X, y, model_name, model):
        """时间序列滚动验证"""
        auc_scores, f1_scores, precision_scores, recall_scores = [], [], [], []
        
        for fold, (train_idx, test_idx) in enumerate(self.tscv.split(X)):
            X_train, X_test = X[train_idx], X[test_idx]
            y_train, y_test = y[train_idx], y[test_idx]
            
            # 克隆模型避免状态污染
            from sklearn.base import clone
            fold_model = clone(model)
            
            # 训练和预测
            fold_model.fit(X_train, y_train)
            y_pred = fold_model.predict(X_test)
            y_prob = fold_model.predict_proba(X_test)[:, 1]
            
            # 计算指标
            auc = roc_auc_score(y_test, y_prob)
            f1 = f1_score(y_test, y_pred, zero_division=0)
            precision = precision_score(y_test, y_pred, zero_division=0)
            recall = recall_score(y_test, y_pred, zero_division=0)
            
            auc_scores.append(auc)
            f1_scores.append(f1)
            precision_scores.append(precision)
            recall_scores.append(recall)
            
            logger.info(f"  [{model_name}] Fold {fold+1}: AUC={auc:.4f}, F1={f1:.4f}, Precision={precision:.4f}, Recall={recall:.4f}")
        
        return {
            'auc_mean': np.mean(auc_scores),
            'auc_std': np.std(auc_scores),
            'f1_mean': np.mean(f1_scores),
            'precision_mean': np.mean(precision_scores),
            'recall_mean': np.mean(recall_scores)
        }
    
    def train_all(self, X, y):
        """训练所有模型"""
        logger.info("开始模型训练...")
        
        for name, model in self.models.items():
            logger.info(f"\n--- 训练 {name} ---")
            metrics = self.walk_forward_validation(X, y, name, model)
            self.results[name] = metrics
            
            logger.info(f"{name} - AUC: {metrics['auc_mean']:.4f} (±{metrics['auc_std']:.4f}), "
                       f"F1: {metrics['f1_mean']:.4f}")
        
        # 选择最优模型
        self.best_model_name = max(self.results, key=lambda k: self.results[k]['auc_mean'])
        self.best_model = self.models[self.best_model_name]
        
        # 用全量数据重新训练
        self.best_model.fit(X, y)
        
        logger.info(f"\n最优模型: {self.best_model_name}")
        logger.info(f"AUC: {self.results[self.best_model_name]['auc_mean']:.4f}")
        
        return self
    
    def get_feature_importance(self, feature_names):
        """获取特征重要性"""
        if self.best_model is None:
            raise ValueError("模型未训练")
        
        if hasattr(self.best_model, 'feature_importances_'):
            importance = self.best_model.feature_importances_
        elif hasattr(self.best_model, 'coef_'):
            importance = np.abs(self.best_model.coef_[0])
        else:
            raise ValueError("模型不支持特征重要性")
        
        importance_df = pd.DataFrame({
            'feature': feature_names,
            'importance': importance
        }).sort_values('importance', ascending=False)
        
        return importance_df
    
    def save_model(self, model_dir='models/'):
        """保存模型"""
        import os
        os.makedirs(model_dir, exist_ok=True)
        
        # 保存模型
        model_path = f"{model_dir}/best_model.pkl"
        joblib.dump(self.best_model, model_path)
        
        # 保存结果
        result_path = f"{model_dir}/results.json"
        import json
        with open(result_path, 'w') as f:
            json.dump({
                'best_model': self.best_model_name,
                'results': self.results
            }, f, indent=2)
        
        logger.info(f"模型保存成功: {model_path}")

# 使用示例
if __name__ == "__main__":
    # 模拟数据
    np.random.seed(42)
    n_days = 250
    n_stocks = 50
    
    dates = pd.date_range('2023-01-01', periods=n_days, freq='B')
    codes = [f'{i:06d}' for i in range(1, n_stocks + 1)]
    
    data = []
    for code in codes:
        base_price = np.random.uniform(10, 100)
        prices = [base_price]
        
        for i in range(1, n_days):
            change = np.random.normal(0, 0.02)
            prices.append(prices[-1] * (1 + change))
        
        for i, price in enumerate(prices):
            data.append({
                'code': code,
                'trade_date': dates[i].strftime('%Y-%m-%d'),
                'close': price,
                'volume': np.random.randint(1e6, 1e8),
                'high': price * np.random.uniform(1.0, 1.02),
                'low': price * np.random.uniform(0.98, 1.0)
            })
    
    df = pd.DataFrame(data)
    
    # 特征工程
    fe = FeatureEngineer()
    df = fe.add_technical_indicators(df)
    df = fe.add_fundamental_factors(df)
    df = fe.add_target_label(df)
    
    # 构建特征矩阵
    X, y, feature_names, valid_data = fe.build_feature_matrix(df)
    
    print(f"特征矩阵形状: {X.shape}")
    print(f"标签分布: {np.bincount(y)}")
    
    # 模型训练
    trainer = AStockModelTrainer(n_splits=5)
    trainer.train_all(X, y)
    
    # 特征重要性
    importance = trainer.get_feature_importance(feature_names)
    print("\n特征重要性:")
    print(importance.head(10))
    
    # 保存模型
    trainer.save_model()
```

**验收标准：**
- [ ] 能够实现技术指标计算
- [ ] 理解时间序列交叉验证
- [ ] 掌握模型评估方法
- [ ] 能够生成详细的模型报告

### 2.3 第三阶段：综合应用（第13-16周）

#### Week 13-14: 数据可视化与报告

**学习目标：**
- 掌握 Tableau 高级功能
- 学会设计数据看板
- 能够生成分析报告

**每日学习计划（3小时/天）：**

| 时间 | 学习内容 | 实践任务 |
|------|---------|---------|
| Day 61 | Tableau 连接数据 | 连接数据库、Excel |
| Day 62 | Tableau 基础图表 | 折线图、柱状图、饼图 |
| Day 63 | Tableau 高级图表 | 散点图、热力图、地图 |
| Day 64 | Tableau 计算字段 | 自定义计算、LOD表达式 |
| Day 65 | Tableau 参数 | 动态参数、筛选器 |
| Day 66 | Tableau 仪表板 | 布局设计、交互 |
| Day 67 | Tableau 故事 | 叙事逻辑、演示 |
| Day 68 | 自动化报告 | Python 生成报告 |
| Day 69 | 项目实践 | 创建完整看板 |
| Day 70 | 项目优化 | 性能优化和用户体验 |

**Week 13-14 项目：股票分析看板**
```python
# 任务要求：
# 1. 使用 Tableau 创建交互式看板
# 2. 使用 Python 生成自动化报告
# 3. 设计数据叙事逻辑
# 4. 优化用户体验

import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import seaborn as sns
from datetime import datetime
import plotly.graph_objects as go
import plotly.express as px
from plotly.subplots import make_subplots

class ReportGenerator:
    """报告生成器"""
    
    def __init__(self, df):
        self.df = df
    
    def generate_market_overview(self, trade_date):
        """生成市场概览"""
        df_date = self.df[self.df['trade_date'] == trade_date]
        
        total_stocks = len(df_date)
        up_stocks = len(df_date[df_date['pct_chg'] > 0])
        down_stocks = len(df_date[df_date['pct_chg'] < 0])
        avg_return = df_date['pct_chg'].mean()
        total_volume = df_date['volume'].sum()
        
        overview = {
            'date': trade_date,
            'total_stocks': total_stocks,
            'up_stocks': up_stocks,
            'down_stocks': down_stocks,
            'avg_return': avg_return,
            'total_volume': total_volume,
            'up_ratio': up_stocks / total_stocks if total_stocks > 0 else 0
        }
        return overview
    
    def generate_industry_analysis(self, trade_date):
        """生成行业分析"""
        df_date = self.df[self.df['trade_date'] == trade_date]
        
        industry_stats = df_date.groupby('industry').agg({
            'code': 'count',
            'pct_chg': ['mean', 'std', 'sum'],
            'volume': 'sum',
            'market_cap': 'sum'
        }).round(4)
        
        industry_stats.columns = ['stock_count', 'avg_return', 'return_std', 'total_return', 'total_volume', 'total_market_cap']
        industry_stats = industry_stats.sort_values('avg_return', ascending=False)
        
        return industry_stats
    
    def generate_top_stocks(self, trade_date, n=10):
        """生成涨幅榜"""
        df_date = self.df[self.df['trade_date'] == trade_date]
        top_stocks = df_date.nlargest(n, 'pct_chg')[
            ['code', 'name', 'close', 'pct_chg', 'volume', 'market_cap']
        ]
        return top_stocks
    
    def generate_technical_analysis(self, code, days=30):
        """生成个股技术分析"""
        df_stock = self.df[self.df['code'] == code].sort_values('trade_date').tail(days)
        
        if df_stock.empty:
            return None
        
        # 技术指标
        df_stock['ma5'] = df_stock['close'].rolling(5).mean()
        df_stock['ma20'] = df_stock['close'].rolling(20).mean()
        df_stock['boll_mid'] = df_stock['close'].rolling(20).mean()
        df_stock['boll_std'] = df_stock['close'].rolling(20).std()
        df_stock['boll_upper'] = df_stock['boll_mid'] + 2 * df_stock['boll_std']
        df_stock['boll_lower'] = df_stock['boll_mid'] - 2 * df_stock['boll_std']
        
        # RSI
        delta = df_stock['close'].diff()
        gain = delta.clip(lower=0).rolling(14).mean()
        loss = (-delta.clip(upper=0)).rolling(14).mean()
        rs = gain / loss
        df_stock['rsi'] = 100 - (100 / (1 + rs))
        
        analysis = {
            'code': code,
            'name': df_stock['name'].iloc[-1],
            'current_price': df_stock['close'].iloc[-1],
            'ma5': df_stock['ma5'].iloc[-1],
            'ma20': df_stock['ma20'].iloc[-1],
            'boll_position': (df_stock['close'].iloc[-1] - df_stock['boll_lower'].iloc[-1]) / (df_stock['boll_upper'].iloc[-1] - df_stock['boll_lower'].iloc[-1]),
            'rsi': df_stock['rsi'].iloc[-1],
            'volume': df_stock['volume'].iloc[-1],
            'signal': self._generate_signal(df_stock)
        }
        
        return analysis
    
    def _generate_signal(self, df):
        """生成交易信号"""
        current_price = df['close'].iloc[-1]
        ma5 = df['ma5'].iloc[-1]
        ma20 = df['ma20'].iloc[-1]
        rsi = df['rsi'].iloc[-1]
        
        signals = []
        
        # MA 信号
        if current_price > ma5 > ma20:
            signals.append("MA多头排列")
        elif current_price < ma5 < ma20:
            signals.append("MA空头排列")
        
        # RSI 信号
        if rsi < 30:
            signals.append("RSI超卖")
        elif rsi > 70:
            signals.append("RSI超买")
        
        return " | ".join(signals) if signals else "无明显信号"
    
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
            f"- 总成交量: {overview['total_volume']:,} 手",
            "",
            "## 行业表现",
            "| 行业 | 个股数量 | 平均涨跌幅 | 总成交量 | 总市值 |",
            "|------|---------|-----------|---------|--------|"
        ]
        
        for industry_name, row in industry.head(10).iterrows():
            lines.append(
                f"| {industry_name} | {row['stock_count']} | "
                f"{row['avg_return']:+.2f}% | {row['total_volume']:,} | {row['total_market_cap']:,.0f} |"
            )
        
        lines.extend([
            "",
            "## 涨幅榜 Top 10",
            "| 代码 | 名称 | 收盘价 | 涨跌幅 | 成交量 | 市值 |",
            "|------|------|--------|--------|--------|------|"
        ])
        
        for _, row in top_stocks.iterrows():
            lines.append(
                f"| {row['code']} | {row['name']} | {row['close']:.2f} | "
                f"{row['pct_chg']:+.2f}% | {row['volume']:,} | {row['market_cap']:,.0f} |"
            )
        
        return "\n".join(lines)
    
    def generate_html_report(self, trade_date):
        """生成 HTML 报告"""
        overview = self.generate_market_overview(trade_date)
        industry = self.generate_industry_analysis(trade_date)
        top_stocks = self.generate_top_stocks(trade_date)
        
        html = f"""
        <!DOCTYPE html>
        <html>
        <head>
            <title>A股市场日报 {trade_date}</title>
            <style>
                body {{ font-family: Arial, sans-serif; margin: 20px; }}
                .header {{ background-color: #f0f0f0; padding: 20px; border-radius: 5px; }}
                .section {{ margin-top: 30px; }}
                table {{ border-collapse: collapse; width: 100%; }}
                th, td {{ border: 1px solid #ddd; padding: 8px; text-align: left; }}
                th {{ background-color: #f2f2f2; }}
                .positive {{ color: red; }}
                .negative {{ color: green; }}
            </style>
        </head>
        <body>
            <div class="header">
                <h1>A股市场日报 {trade_date}</h1>
                <p>生成时间: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}</p>
            </div>
            
            <div class="section">
                <h2>市场概览</h2>
                <p>总计股票: {overview['total_stocks']} 只</p>
                <p>上涨股票: {overview['up_stocks']} 只 ({overview['up_ratio']:.1%})</p>
                <p>下跌股票: {overview['down_stocks']} 只</p>
                <p>平均涨跌幅: <span class="{'positive' if overview['avg_return'] >= 0 else 'negative'}">{overview['avg_return']:+.2f}%</span></p>
                <p>总成交量: {overview['total_volume']:,} 手</p>
            </div>
            
            <div class="section">
                <h2>行业表现</h2>
                <table>
                    <tr>
                        <th>行业</th>
                        <th>个股数量</th>
                        <th>平均涨跌幅</th>
                        <th>总成交量</th>
                        <th>总市值</th>
                    </tr>
        """
        
        for industry_name, row in industry.head(10).iterrows():
            color = 'positive' if row['avg_return'] >= 0 else 'negative'
            html += f"""
                    <tr>
                        <td>{industry_name}</td>
                        <td>{row['stock_count']}</td>
                        <td class="{color}">{row['avg_return']:+.2f}%</td>
                        <td>{row['total_volume']:,}</td>
                        <td>{row['total_market_cap']:,.0f}</td>
                    </tr>
            """
        
        html += """
                </table>
            </div>
            
            <div class="section">
                <h2>涨幅榜 Top 10</h2>
                <table>
                    <tr>
                        <th>代码</th>
                        <th>名称</th>
                        <th>收盘价</th>
                        <th>涨跌幅</th>
                        <th>成交量</th>
                        <th>市值</th>
                    </tr>
        """
        
        for _, row in top_stocks.iterrows():
            color = 'positive' if row['pct_chg'] >= 0 else 'negative'
            html += f"""
                    <tr>
                        <td>{row['code']}</td>
                        <td>{row['name']}</td>
                        <td>{row['close']:.2f}</td>
                        <td class="{color}">{row['pct_chg']:+.2f}%</td>
                        <td>{row['volume']:,}</td>
                        <td>{row['market_cap']:,.0f}</td>
                    </tr>
            """
        
        html += """
                </table>
            </div>
        </body>
        </html>
        """
        
        return html

# 使用示例
if __name__ == "__main__":
    # 模拟数据
    np.random.seed(42)
    dates = pd.date_range('2024-01-01', periods=30, freq='B')
    codes = [f'{i:06d}' for i in range(1, 101)]
    
    data = []
    for code in codes:
        base_price = np.random.uniform(10, 100)
        for date in dates:
            change = np.random.normal(0, 0.02)
            price = base_price * (1 + change)
            volume = np.random.randint(1e5, 1e7)
            industry = np.random.choice(['金融', '科技', '消费', '制造', '医药'])
            market_cap = price * np.random.randint(1e8, 1e10)
            
            data.append({
                'code': code,
                'name': f'股票{code}',
                'trade_date': date.strftime('%Y-%m-%d'),
                'close': price,
                'pct_chg': change * 100,
                'volume': volume,
                'industry': industry,
                'market_cap': market_cap
            })
    
    df = pd.DataFrame(data)
    
    # 生成报告
    generator = ReportGenerator(df)
    trade_date = '2024-01-31'
    
    # Markdown 报告
    markdown_report = generator.generate_markdown_report(trade_date)
    with open(f'report_{trade_date}.md', 'w', encoding='utf-8') as f:
        f.write(markdown_report)
    
    # HTML 报告
    html_report = generator.generate_html_report(trade_date)
    with open(f'report_{trade_date}.html', 'w', encoding='utf-8') as f:
        f.write(html_report)
    
    print(f"报告生成完成: report_{trade_date}.md 和 report_{trade_date}.html")
```

**验收标准：**
- [ ] 能够使用 Tableau 创建交互式看板
- [ ] 掌握报告生成技巧
- [ ] 理解数据叙事原则
- [ ] 能够生成多种格式的报告

#### Week 15-16: 项目优化与部署

**学习目标：**
- 掌握 Docker 基础
- 理解 CI/CD 流程
- 学会性能优化

**每日学习计划（3小时/天）：**

| 时间 | 学习内容 | 实践任务 |
|------|---------|---------|
| Day 71 | Docker 基础 | 镜像、容器、Dockerfile |
| Day 72 | Docker 进阶 | 数据卷、网络、多阶段构建 |
| Day 73 | docker-compose | 服务编排、依赖管理 |
| Day 74 | CI/CD 基础 | GitHub Actions |
| Day 75 | 代码质量检查 | lint、test、coverage |
| Day 76 | 性能优化 | 查询优化、内存优化 |
| Day 77 | 监控和日志 | 日志收集、性能监控 |
| Day 78 | 项目部署 | 生产环境部署 |
| Day 79 | 项目文档 | 完善项目文档 |
| Day 80 | 项目总结 | 项目复盘和总结 |

**Week 15-16 项目：项目部署和优化**
```dockerfile
# Dockerfile
FROM python:3.11-slim

# 设置工作目录
WORKDIR /app

# 安装系统依赖
RUN apt-get update && apt-get install -y \
    gcc \
    g++ \
    && rm -rf /var/lib/apt/lists/*

# 复制依赖文件
COPY requirements.txt .

# 安装 Python 依赖
RUN pip install --no-cache-dir -r requirements.txt

# 复制项目代码
COPY . .

# 设置环境变量
ENV PYTHONPATH=/app
ENV PYTHONUNBUFFERED=1

# 创建日志目录
RUN mkdir -p /app/logs

# 暴露端口
EXPOSE 8000

# 启动命令
CMD ["python", "src/main.py", "--mode", "full"]
```

```yaml
# docker-compose.yml
version: '3.8'

services:
  # PostgreSQL 数据库
  postgres:
    image: postgres:15-alpine
    container_name: astock_postgres
    environment:
      POSTGRES_USER: astock_user
      POSTGRES_PASSWORD: astock_pass
      POSTGRES_DB: astock
    ports:
      - "5432:5432"
    volumes:
      - postgres_data:/var/lib/postgresql/data
      - ./sql/init:/docker-entrypoint-initdb.d
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U astock_user -d astock"]
      interval: 10s
      timeout: 5s
      retries: 5

  # Redis 缓存
  redis:
    image: redis:7-alpine
    container_name: astock_redis
    ports:
      - "6379:6379"
    volumes:
      - redis_data:/data
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 10s
      timeout: 5s
      retries: 3

  # Jupyter Notebook
  jupyter:
    image: jupyter/pyspark-notebook:spark-3.4.0
    container_name: astock_jupyter
    environment:
      JUPYTER_ENABLE_LAB: yes
      JUPYTER_TOKEN: astock_token
    ports:
      - "8888:8888"
    volumes:
      - ./notebooks:/home/jovyan/work
      - ./src:/home/jovyan/src
      - ./data:/home/jovyan/data
    depends_on:
      postgres:
        condition: service_healthy
      redis:
        condition: service_healthy

  # 应用服务
  app:
    build: .
    container_name: astock_app
    environment:
      DATABASE_URL: postgresql://astock_user:astock_pass@postgres:5432/astock
      REDIS_URL: redis://redis:6379
      LOG_LEVEL: INFO
    volumes:
      - ./data:/app/data
      - ./logs:/app/logs
    ports:
      - "8000:8000"
    depends_on:
      postgres:
        condition: service_healthy
      redis:
        condition: service_healthy
    restart: unless-stopped

  # Nginx 反向代理
  nginx:
    image: nginx:alpine
    container_name: astock_nginx
    ports:
      - "80:80"
      - "443:443"
    volumes:
      - ./nginx/nginx.conf:/etc/nginx/nginx.conf
      - ./nginx/ssl:/etc/nginx/ssl
    depends_on:
      - app
    restart: unless-stopped

volumes:
  postgres_data:
  redis_data:
```

```yaml
# .github/workflows/ci-cd.yml
name: CI/CD Pipeline

on:
  push:
    branches: [ main, develop ]
  pull_request:
    branches: [ main ]

jobs:
  test:
    runs-on: ubuntu-latest
    
    services:
      postgres:
        image: postgres:15
        env:
          POSTGRES_USER: test_user
          POSTGRES_PASSWORD: test_pass
          POSTGRES_DB: test_db
        options: >-
          --health-cmd pg_isready
          --health-interval 10s
          --health-timeout 5s
          --health-retries 5
        ports:
          - 5432:5432
      
      redis:
        image: redis:7
        options: >-
          --health-cmd "redis-cli ping"
          --health-interval 10s
          --health-timeout 5s
          --health-retries 3
        ports:
          - 6379:6379
    
    steps:
    - uses: actions/checkout@v3
    
    - name: Set up Python
      uses: actions/setup-python@v4
      with:
        python-version: '3.11'
    
    - name: Install dependencies
      run: |
        python -m pip install --upgrade pip
        pip install -r requirements.txt
        pip install pytest pytest-cov
    
    - name: Lint with ruff
      run: ruff check src/ tests/
    
    - name: Type check with mypy
      run: mypy src/
    
    - name: Test with pytest
      env:
        DATABASE_URL: postgresql://test_user:test_pass@localhost:5432/test_db
        REDIS_URL: redis://localhost:6379
      run: |
        pytest tests/ -v --cov=src --cov-report=xml
    
    - name: Upload coverage to Codecov
      uses: codecov/codecov-action@v3
      with:
        file: ./coverage.xml
        flags: unittests
        name: codecov-umbrella
        fail_ci_if_error: true

  build-and-push:
    needs: test
    runs-on: ubuntu-latest
    if: github.ref == 'refs/heads/main'
    
    steps:
    - uses: actions/checkout@v3
    
    - name: Set up Docker Buildx
      uses: docker/setup-buildx-action@v2
    
    - name: Log in to Docker Hub
      uses: docker/login-action@v2
      with:
        username: ${{ secrets.DOCKER_USERNAME }}
        password: ${{ secrets.DOCKER_PASSWORD }}
    
    - name: Build and push
      uses: docker/build-push-action@v4
      with:
        context: .
        platforms: linux/amd64,linux/arm64
        push: true
        tags: |
          yourname/astock-analytics:latest
          yourname/astock-analytics:${{ github.sha }}
        cache-from: type=gha
        cache-to: type=gha,mode=max

  deploy:
    needs: build-and-push
    runs-on: ubuntu-latest
    if: github.ref == 'refs/heads/main'
    
    steps:
    - uses: actions/checkout@v3
    
    - name: Deploy to server
      uses: appleboy/ssh-action@v0.1.5
      with:
        host: ${{ secrets.SERVER_HOST }}
        username: ${{ secrets.SERVER_USER }}
        key: ${{ secrets.SERVER_SSH_KEY }}
        script: |
          cd /opt/astock-analytics
          git pull origin main
          docker-compose down
          docker-compose pull
          docker-compose up -d
          docker system prune -f
```

**验收标准：**
- [ ] 能够编写 Dockerfile
- [ ] 理解容器化部署
- [ ] 掌握基础的性能优化技巧
- [ ] 能够配置 CI/CD 流程

---

## 三、学习资源和工具

### 3.1 推荐学习资源

| 类型 | 资源名称 | 链接 | 说明 |
|------|---------|------|------|
| **Python** | 《Python数据分析》 | 书籍 | Pandas 作者编写 |
| **SQL** | 《SQL必知必会》 | 书籍 | SQL 入门经典 |
| **机器学习** | 《机器学习实战》 | 书籍 | 实战导向 |
| **可视化** | Tableau 官方教程 | 在线 | 免费基础教程 |
| **实践** | Kaggle | 平台 | 真实数据集和竞赛 |

### 3.2 必备工具

| 工具类型 | 工具名称 | 用途 |
|---------|---------|------|
| **开发环境** | VS Code | 代码编辑 |
| **数据库** | PostgreSQL | 数据存储 |
| **版本控制** | Git | 代码管理 |
| **容器化** | Docker | 环境部署 |
| **项目管理** | Trello | 任务管理 |

---

## 四、项目成果展示

### 4.1 项目交付物清单

| 类别 | 文件/内容 | 说明 |
|------|----------|------|
| **代码** | src/ | 源代码目录 |
| **数据** | data/ | 示例数据 |
| **文档** | docs/ | 项目文档 |
| **测试** | tests/ | 单元测试 |
| **配置** | config/ | 配置文件 |
| **部署** | docker-compose.yml | 容器编排 |

### 4.2 项目演示要点

1. **数据采集演示**
   - 展示 API 调用过程
   - 演示数据存储

2. **数据处理演示**
   - 展示数据清洗流程
   - 演示质量检查

3. **模型训练演示**
   - 展示特征工程
   - 演示模型评估

4. **可视化演示**
   - 展示 Tableau 看板
   - 演示报告生成

---

## 五、总结和建议

### 5.1 学习建议

1. **循序渐进**：按照计划逐步学习，不要急于求成
2. **动手实践**：理论学习要结合实际项目
3. **及时总结**：定期回顾学习成果
4. **寻求帮助**：遇到问题及时请教

### 5.2 项目建议

1. **代码规范**：遵循 PEP 8 规范
2. **文档完善**：及时更新文档
3. **测试覆盖**：编写单元测试
4. **版本管理**：使用 Git 进行版本控制

### 5.3 职业发展建议

1. **持续学习**：数据分析技术更新快
2. **积累经验**：多参与实际项目
3. **建立网络**：积极参与社区
4. **提升软技能**：沟通、协作、表达

通过这个详细的实施计划，你将能够系统性地掌握数据分析的核心技能，为未来的职业发展打下坚实的基础。祝你学习顺利！