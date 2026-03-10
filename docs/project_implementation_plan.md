# A股智能数据分析平台 - 项目实施计划

> 本文档提供详细的项目实施步骤，帮助你按计划推进项目学习与开发。

---

## 一、项目实施总览

### 1.1 实施阶段划分

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                          项目实施路线图                                       │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Phase 1: 环境搭建与基础理解                                                 │
│  ├─ 时间: 第1周                                                             │
│  └─ 目标: 完成开发环境配置，理解项目架构                                      │
│                                                                             │
│  Phase 2: 数据采集与存储实现                                                 │
│  ├─ 时间: 第2周                                                             │
│  └─ 目标: 实现数据采集功能，理解 ETL 流程                                    │
│                                                                             │
│  Phase 3: 数据清洗与质量检查                                                 │
│  ├─ 时间: 第3周                                                             │
│  └─ 目标: 完成数据清洗，建立质量检查机制                                      │
│                                                                             │
│  Phase 4: 数据分析与特征工程                                                 │
│  ├─ 时间: 第4周                                                             │
│  └─ 目标: 掌握 SQL 分析，理解特征工程                                        │
│                                                                             │
│  Phase 5: 机器学习建模                                                       │
│  ├─ 时间: 第5-6周                                                           │
│  └─ 目标: 完成模型训练与回测，理解防泄露机制                                  │
│                                                                             │
│  Phase 6: 可视化与报告                                                       │
│  ├─ 时间: 第7周                                                             │
│  └─ 目标: 完成 Tableau 看板，生成分析报告                                    │
│                                                                             │
│  Phase 7: 工程化与部署                                                       │
│  ├─ 时间: 第8周                                                             │
│  └─ 目标: 完成 Docker 部署，配置 Airflow 调度                               │
│                                                                             │
│  Phase 8: 项目优化与面试准备                                                 │
│  ├─ 时间: 第9-10周                                                          │
│  └─ 目标: 优化代码，准备面试材料                                             │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 1.2 时间规划表

| 阶段 | 时间 | 主要任务 | 交付物 |
|------|------|---------|--------|
| Phase 1 | 第1周 | 环境搭建 | 可运行的开发环境 |
| Phase 2 | 第2周 | 数据采集 | 数据采集脚本 + 示例数据 |
| Phase 3 | 第3周 | 数据清洗 | 清洗后的数据 + DQ检查报告 |
| Phase 4 | 第4周 | 数据分析 | SQL 脚本 + 特征工程代码 |
| Phase 5 | 第5-6周 | 机器学习 | 训练好的模型 + 回测报告 |
| Phase 6 | 第7周 | 可视化 | Tableau 看板 + 分析报告 |
| Phase 7 | 第8周 | 工程化 | Docker 配置 + Airflow DAG |
| Phase 8 | 第9-10周 | 优化 | 优化代码 + 面试材料 |

---

## 二、Phase 1：环境搭建（第1周）

### 2.1 目标

- 配置完整的开发环境
- 理解项目目录结构
- 能够运行现有代码

### 2.2 任务清单

#### Day 1-2：安装配置

```
□ 安装 Python 3.11
  - Windows: 从 python.org 下载安装
  - 验证: python --version

□ 安装 Git
  - 配置用户名和邮箱
  - 生成 SSH Key（可选）

□ 安装 VS Code
  - 安装 Python 插件
  - 安装 Git 插件

□ 克隆项目
  - git clone <项目地址>
  - 熟悉目录结构
```

#### Day 3-4：环境配置

```
□ 创建虚拟环境
  python -m venv venv
  venv\Scripts\activate    # Windows
  source venv/bin/activate # Linux/Mac

□ 安装依赖
  pip install -r requirements.txt

□ 验证安装
  python -c "import akshare; print('OK')"
  python -c "import baostock; print('OK')"
  python -c "import pandas; print('OK')"
```

#### Day 5-6：数据库配置

```
□ 安装 PostgreSQL
  - 下载安装 PostgreSQL 15
  - 记住密码

□ 创建数据库
  CREATE DATABASE astock;

□ 执行建表脚本
  psql -U postgres -d astock -f sql/init/create_tables.sql

□ 验证表创建
  \dt ods.*
  \dt dwd.*
  \dt dws.*
  \dt ads.*
```

#### Day 7：项目理解

```
□ 阅读项目文档
  - README.md
  - docs/quick_start.md
  - docs/software_architecture.md

□ 理解目录结构
  - src/ 源代码目录
  - sql/ SQL 脚本目录
  - tests/ 测试目录
  - notebooks/ 分析笔记本

□ 尝试运行主程序
  python src/main.py --help
```

### 2.3 学习资源

| 资源 | 用途 |
|------|------|
| Python 官方文档 | 基础语法 |
| PostgreSQL 官方文档 | 数据库操作 |
| 项目 README | 项目概览 |

---

## 三、Phase 2：数据采集（第2周）

### 3.1 目标

- 理解数据采集流程
- 掌握 AKShare/baostock 使用
- 能够独立获取股票数据

### 3.2 任务清单

#### Day 1-2：理解数据源

```
□ 学习 AKShare 文档
  - 官网: https://akshare.akfamily.xyz/
  - 重点: 股票数据接口

□ 学习 baostock 文档
  - 官网: http://baostock.com/
  - 重点: 历史行情接口

□ 测试接口
  # 测试 AKShare
  import akshare as ak
  df = ak.stock_info_a_code_name()
  print(df.head())

  # 测试 baostock
  import baostock as bs
  bs.login()
  rs = bs.query_history_k_data_plus(
      "sh.000001",
      "date,code,open,high,low,close,volume",
      start_date='2024-01-01',
      end_date='2024-01-31'
  )
```

#### Day 3-4：阅读采集代码

```
□ 阅读 fetch_akshare.py
  - 理解 AStockDataFetcher 类设计
  - 理解各方法的作用
  - 记录疑问点

□ 阅读 pipeline.py
  - 理解 run_daily_ingestion 函数
  - 理解 save_to_parquet 函数
  - 理解并行采集逻辑

□ 绘制流程图
  - 画出数据采集的完整流程
  - 标注关键节点
```

#### Day 5-6：实践数据采集

```
□ 运行采集脚本
  python src/main.py --mode ingest --date 2024-01-15

□ 检查采集结果
  - 查看 data/ods/ 目录
  - 确认 Parquet 文件生成
  - 用 Pandas 读取验证

□ 分析采集日志
  - 成功/失败数量
  - 失败原因分析

□ 尝试修改参数
  - 修改采集日期范围
  - 修改并行线程数
  - 观察性能变化
```

#### Day 7：总结与实践

```
□ 编写测试采集脚本
  - 单独采集一只股票的数据
  - 保存为 CSV 和 Parquet 格式

□ 记录学习笔记
  - AKShare 常用接口
  - baostock 常用接口
  - 遇到的问题和解决方案
```

### 3.3 实践练习

```python
# 练习1: 获取指定股票的日线数据
# 要求: 获取 600519 (贵州茅台) 2023年全年的日线数据

# 练习2: 获取所有 A 股股票列表
# 要求: 获取股票代码和名称，保存为 CSV

# 练习3: 获取财务数据
# 要求: 获取某只股票的 PE/PB/ROE 等指标
```

---

## 四、Phase 3：数据清洗与质量检查（第3周）

### 4.1 目标

- 理解数据清洗流程
- 掌握 PySpark 基础
- 建立数据质量意识

### 4.2 任务清单

#### Day 1-2：理解数据清洗

```
□ 阅读 DWD 清洗代码
  - src/bigdata/dwd_transform.py
  - 理解清洗逻辑

□ 学习 PySpark 基础
  - SparkSession 创建
  - DataFrame 操作
  - 常用转换函数

□ 理解清洗规则
  - 空值处理: filter + isNotNull
  - 类型转换: cast
  - 去重: dropDuplicates
  - 业务规则: high >= close >= low
```

#### Day 3-4：数据质量检查

```
□ 阅读 DQ 检查代码
  - src/quality/dq_check.py
  - 理解四维检查框架

□ 理解检查维度
  - 完整性: 空值检查
  - 唯一性: 主键重复
  - 一致性: 业务规则
  - 及时性: 数据延迟

□ 运行质量检查
  # 使用测试数据验证
  pytest tests/test_data_quality.py -v
```

#### Day 5-6：实践数据清洗

```
□ 使用 Pandas 模拟清洗
  import pandas as pd

  # 读取原始数据
  df = pd.read_parquet('data/ods/...')

  # 空值处理
  df = df.dropna(subset=['close', 'volume'])

  # 类型转换
  df['close'] = df['close'].astype(float)

  # 业务规则
  df = df[(df['high'] >= df['close']) & 
          (df['close'] >= df['low']) & 
          (df['low'] > 0)]

  # 去重
  df = df.drop_duplicates(subset=['code', 'trade_date'])

□ 设计自定义检查规则
  - 为某个字段设计检查逻辑
  - 编写检查函数
  - 编写单元测试
```

#### Day 7：总结与实践

```
□ 编写数据质量报告
  - 数据概况
  - 质量问题
  - 处理方案

□ 记录学习笔记
  - 数据清洗最佳实践
  - 常见数据质量问题
```

---

## 五、Phase 4：数据分析与特征工程（第4周）

### 5.1 目标

- 掌握 SQL 窗口函数
- 理解特征工程流程
- 能够计算技术指标

### 5.2 任务清单

#### Day 1-2：SQL 窗口函数

```
□ 学习窗口函数语法
  - PARTITION BY
  - ORDER BY
  - ROWS BETWEEN

□ 练习常见场景
  -- 移动平均
  SELECT code, trade_date, close,
    AVG(close) OVER (
      PARTITION BY code 
      ORDER BY trade_date 
      ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
    ) AS ma5
  FROM stock_daily_price;

  -- 排名
  SELECT code, trade_date, pct_chg,
    RANK() OVER (
      PARTITION BY trade_date 
      ORDER BY pct_chg DESC
    ) AS daily_rank
  FROM stock_daily_price;

□ 完成练习题
  - LeetCode Database 题 176-180
  - 牛客网 SQL 题
```

#### Day 3-4：技术指标计算

```
□ 理解技术指标
  - MA (移动平均线)
  - BOLL (布林带)
  - RSI (相对强弱指标)
  - MACD (指数平滑异同移动平均线)

□ 阅读 DWS SQL
  - sql/dws/dws_technical_indicators.sql
  - 理解计算逻辑

□ 使用 SQL 计算指标
  -- 布林带
  SELECT 
    code,
    trade_date,
    close,
    AVG(close) OVER w AS boll_mid,
    AVG(close) OVER w + 2 * STDDEV(close) OVER w AS boll_upper,
    AVG(close) OVER w - 2 * STDDEV(close) OVER w AS boll_lower
  FROM stock_daily_price
  WINDOW w AS (PARTITION BY code ORDER BY trade_date ROWS 19 PRECEDING);
```

#### Day 5-6：特征工程

```
□ 阅读特征工程代码
  - src/ml/feature_engineering.py
  - 理解特征计算逻辑

□ 理解特征类型
  - 技术因子: MA/布林带/RSI/动量
  - 财务因子: PE/PB/ROE/增长率
  - 资金因子: 基金持仓/机构数量

□ 理解行业中性化
  # 行业中性化公式
  factor_neutral = factor - industry_mean

  # Python 实现
  industry_mean = df.groupby(['trade_date', 'industry'])['factor'].transform('mean')
  df['factor_neutral'] = df['factor'] - industry_mean
```

#### Day 7：总结与实践

```
□ 使用 Pandas 计算技术指标
  # MA
  df['ma5'] = df.groupby('code')['close'].transform(
      lambda x: x.rolling(5).mean()
  )

  # RSI
  def calc_rsi(series, window=14):
      delta = series.diff()
      gain = delta.clip(lower=0).rolling(window).mean()
      loss = (-delta.clip(upper=0)).rolling(window).mean()
      rs = gain / loss
      return 100 - (100 / (1 + rs))

  df['rsi'] = df.groupby('code')['close'].transform(calc_rsi)

□ 完成 Notebook 练习
  - 运行 notebooks/01_eda_analysis.ipynb
  - 尝试修改分析维度
```

---

## 六、Phase 5：机器学习建模（第5-6周）

### 6.1 目标

- 理解机器学习流程
- 掌握模型训练与评估
- 理解防数据泄露机制

### 6.2 任务清单

#### Week 5 Day 1-2：机器学习基础

```
□ 学习 Scikit-learn 基础
  - 数据预处理: StandardScaler, SimpleImputer
  - 模型训练: fit, predict
  - 模型评估: accuracy, precision, recall, AUC

□ 理解分类问题
  - 二分类任务定义
  - 评估指标含义
  - 类别不平衡问题

□ 练习基础代码
  from sklearn.model_selection import train_test_split
  from sklearn.ensemble import RandomForestClassifier
  from sklearn.metrics import classification_report

  X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2)
  model = RandomForestClassifier()
  model.fit(X_train, y_train)
  y_pred = model.predict(X_test)
  print(classification_report(y_test, y_pred))
```

#### Week 5 Day 3-4：时间序列验证

```
□ 理解数据泄露问题
  - 什么是数据泄露?
  - 为什么不能用 KFold?
  - 时间序列数据的特点

□ 学习 TimeSeriesSplit
  from sklearn.model_selection import TimeSeriesSplit

  tscv = TimeSeriesSplit(n_splits=5)
  for train_idx, test_idx in tscv.split(X):
      print(f"Train: {train_idx[:5]}...{train_idx[-5:]}")
      print(f"Test: {test_idx[:5]}...{test_idx[-5:]}")

□ 对比实验
  - 使用 KFold 和 TimeSeriesSplit 分别训练
  - 对比评估结果
  - 分析差异原因
```

#### Week 5 Day 5-7：模型训练实践

```
□ 阅读模型训练代码
  - src/ml/model_train.py
  - 理解训练流程

□ 运行模型训练
  python src/main.py --mode train --date 2024-01-15

□ 分析训练结果
  - 各模型 AUC 对比
  - 特征重要性排序
  - 混淆矩阵分析

□ 记录学习笔记
  - 模型选择依据
  - 超参数含义
  - 评估指标解读
```

#### Week 6 Day 1-3：策略回测

```
□ 理解回测框架
  - src/ml/backtest.py
  - 理解回测逻辑

□ 理解回测指标
  - 总收益率
  - 年化收益率
  - 最大回撤
  - 夏普比率
  - 胜率

□ 运行回测
  # 使用历史数据回测
  df_result = backtester.run(df_pred)
  metrics = backtester.calc_performance(df_result)
  print(metrics)
```

#### Week 6 Day 4-7：模型优化

```
□ 特征优化
  - 添加新特征
  - 特征筛选
  - 特征变换

□ 模型调参
  - GridSearchCV
  - 参数范围设定
  - 交叉验证

□ 防过拟合
  - 正则化
  - 早停
  - 集成学习

□ 记录实验结果
  - 实验日志
  - 模型对比
  - 最终选择
```

---

## 七、Phase 6：可视化与报告（第7周）

### 7.1 目标

- 掌握 Tableau 基础
- 能够设计数据看板
- 生成分析报告

### 7.2 任务清单

#### Day 1-2：Tableau 基础

```
□ 安装 Tableau Desktop
  - 下载安装
  - 激活试用

□ 学习基础操作
  - 连接数据源
  - 创建工作表
  - 创建仪表板

□ 练习可视化
  - 折线图: 价格趋势
  - 柱状图: 行业对比
  - 散点图: 相关性分析
  - 热力图: 涨跌分布
```

#### Day 3-4：看板设计

```
□ 设计看板布局
  - 大盘概览
  - 个股分析
  - 行业分析
  - 模型结果

□ 创建计算字段
  // 涨跌颜色
  IF [pct_chg] > 0 THEN "上涨" ELSE "下跌" END

  // 市值分层
  IF [market_cap] > 100000000000 THEN "大盘股"
  ELSEIF [market_cap] > 20000000000 THEN "中盘股"
  ELSE "小盘股"
  END

□ 添加交互功能
  - 筛选器
  - 参数
  - 动作
```

#### Day 5-6：报告生成

```
□ 阅读报告生成代码
  - src/analysis/report_generator.py
  - 理解报告结构

□ 运行报告生成
  python src/main.py --mode report --date 2024-01-15

□ 自定义报告模板
  - 添加新章节
  - 修改图表样式
  - 调整内容顺序
```

#### Day 7：总结与展示

```
□ 完善可视化作品
  - 优化配色
  - 添加标题说明
  - 检查交互体验

□ 录制演示视频
  - 5分钟项目演示
  - 讲解核心功能
  - 展示技术亮点

□ 发布作品
  - Tableau Public 发布
  - GitHub 更新
  - 简历更新
```

---

## 八、Phase 7：工程化与部署（第8周）

### 8.1 目标

- 掌握 Docker 基础
- 理解 Airflow 调度
- 实现自动化部署

### 8.2 任务清单

#### Day 1-2：Docker 基础

```
□ 安装 Docker
  - Windows: Docker Desktop
  - 验证: docker --version

□ 学习 Docker 基础
  - 镜像和容器
  - Dockerfile 编写
  - docker-compose 使用

□ 阅读项目 Docker 配置
  - Dockerfile
  - docker-compose.yml
```

#### Day 3-4：容器化部署

```
□ 构建镜像
  docker build -t astock-analytics .

□ 启动服务
  docker-compose up -d postgres jupyter

□ 验证服务
  - PostgreSQL: localhost:5432
  - Jupyter: localhost:8888
```

#### Day 5-6：Airflow 调度

```
□ 学习 Airflow 基础
  - DAG 概念
  - Task 定义
  - 依赖关系

□ 阅读 DAG 代码
  - dags/astock_daily_pipeline.py
  - 理解任务流程

□ 配置调度
  - 修改调度时间
  - 配置告警邮箱
  - 测试任务执行
```

#### Day 7：CI/CD 配置

```
□ 创建 GitHub Actions
  - 代码检查
  - 单元测试
  - 自动构建

□ 配置自动化流程
  - push 触发测试
  - merge 触发部署
```

---

## 九、Phase 8：项目优化与面试准备（第9-10周）

### 9.1 目标

- 优化代码质量
- 准备面试材料
- 模拟面试练习

### 9.2 任务清单

#### Week 9：代码优化

```
□ 代码规范
  - 使用 Black 格式化
  - 使用 Pylint 检查
  - 添加类型注解

□ 性能优化
  - 分析性能瓶颈
  - 优化慢查询
  - 减少内存占用

□ 文档完善
  - 更新 README
  - 补充代码注释
  - 完善技术文档

□ 测试覆盖
  - 补充单元测试
  - 达到 75% 覆盖率
  - 修复发现的 Bug
```

#### Week 10：面试准备

```
□ 准备项目介绍
  - 1分钟版本
  - 3分钟版本
  - 5分钟版本

□ 准备技术问题
  - 数据采集相关问题
  - 数据质量相关问题
  - 机器学习相关问题
  - 系统设计相关问题

□ 准备行为问题
  - 项目难点
  - 解决方案
  - 收获成长

□ 模拟面试
  - 录制自我介绍
  - 模拟技术答辩
  - 记录改进点

□ 准备简历
  - 项目描述精炼
  - 技术亮点突出
  - 量化成果明确
```

---

## 十、每日时间安排建议

### 10.1 工作日（2小时）

| 时间段 | 活动 | 时长 |
|--------|------|------|
| 早起/午休 | 阅读文档/理论学习 | 30分钟 |
| 晚上 | 代码实践/练习 | 90分钟 |

### 10.2 周末（4-6小时）

| 时间段 | 活动 | 时长 |
|--------|------|------|
| 上午 | 系统学习/项目开发 | 2-3小时 |
| 下午 | 实践练习/笔记整理 | 2-3小时 |
| 晚上 | 复习总结/面试准备 | 1小时 |

---

## 十一、学习效果检验

### 11.1 阶段性检验清单

```
Phase 1 完成检验:
□ 能独立配置开发环境
□ 能运行项目代码
□ 理解项目架构

Phase 2 完成检验:
□ 能使用 AKShare/baostock 获取数据
□ 理解 ETL 流程
□ 能独立编写采集脚本

Phase 3 完成检验:
□ 能使用 Pandas 清洗数据
□ 理解数据质量检查框架
□ 能设计自定义检查规则

Phase 4 完成检验:
□ 能编写窗口函数 SQL
□ 理解技术指标计算
□ 能实现特征工程代码

Phase 5 完成检验:
□ 理解机器学习流程
□ 能解释防数据泄露机制
□ 能评估模型效果

Phase 6 完成检验:
□ 能使用 Tableau 创建看板
□ 能生成分析报告
□ 有完整的可视化作品

Phase 7 完成检验:
□ 能使用 Docker 部署
□ 理解 Airflow 调度
□ 能配置 CI/CD

Phase 8 完成检验:
□ 代码质量达标
□ 能流畅介绍项目
□ 面试问题能答上来
```

### 11.2 能力自评表

| 能力项 | 自评 (1-5) | 目标 | 差距 |
|--------|-----------|------|------|
| Python 编程 | | 4 | |
| SQL 编写 | | 4 | |
| 数据清洗 | | 4 | |
| 数据分析 | | 4 | |
| 机器学习 | | 3 | |
| 数据可视化 | | 3 | |
| 系统设计 | | 3 | |
| 项目表达 | | 4 | |

---

## 十二、资源与支持

### 12.1 学习资源

| 类型 | 资源 | 用途 |
|------|------|------|
| 书籍 | 《Python数据分析》 | Pandas 操作 |
| 书籍 | 《SQL必知必会》 | SQL 基础 |
| 书籍 | 《机器学习实战》 | ML 入门 |
| 视频 | B站数据分析教程 | 系统学习 |
| 平台 | LeetCode Database | SQL 练习 |
| 平台 | Kaggle | ML 实践 |

### 12.2 常见问题解答

**Q1: 某个阶段学不完怎么办？**
```
可以适当延长，但不要超过原定时间的 1.5 倍。
重点是理解核心概念，而非完成所有任务。
```

**Q2: 遇到代码运行错误怎么办？**
```
1. 仔细阅读错误信息
2. 搜索错误信息找解决方案
3. 检查依赖版本是否匹配
4. 在项目 Issues 中提问
```

**Q3: 如何平衡学习和工作？**
```
1. 利用碎片时间学习理论
2. 固定时间进行实践
3. 周末集中攻克难点
4. 保持进度但不急于求成
```

---

## 十三、总结

这个实施计划旨在帮助你：

1. **系统学习** - 按阶段循序渐进
2. **动手实践** - 每个阶段都有实践任务
3. **检验效果** - 明确的检验标准
4. **准备面试** - 最终目标是通过面试

关键成功因素：
- **坚持执行** - 按计划推进
- **主动学习** - 不懂就查就问
- **记录总结** - 形成自己的知识体系
- **实践为主** - 多动手少看视频

祝你学习顺利，早日找到理想的数据分析工作！