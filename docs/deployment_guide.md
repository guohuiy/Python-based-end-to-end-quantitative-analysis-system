# A股智能数据分析平台 - 部署实施指南

> 本文档提供完整的项目部署、实施、测试和使用说明，帮助您快速上手并运行整个数据分析平台。

---

## 目录

1. [环境要求](#一环境要求)
2. [部署指南](#二部署指南)
3. [实施指南](#三实施指南)
4. [测试指南](#四测试指南)
5. [使用说明](#五使用说明)
6. [常见问题](#六常见问题)

---

## 一、环境要求

### 1.1 硬件要求

| 组件 | 最低配置 | 推荐配置 |
|------|---------|---------|
| CPU | 4核 | 8核+ |
| 内存 | 16GB | 32GB+ |
| 磁盘 | 50GB | 200GB+ SSD |
| 网络 | 宽带 | 企业级网络 |

### 1.2 软件要求

| 软件 | 版本 | 用途 |
|------|------|------|
| Python | 3.11+ | 核心运行环境 |
| Docker | 24.0+ | 容器化部署 |
| Docker Compose | 2.20+ | 服务编排 |
| Git | 2.40+ | 版本控制 |
| JDK | 11+ | PySpark 依赖 |

### 1.3 操作系统支持

- Windows 10/11 (WSL2)
- Ubuntu 20.04/22.04
- macOS 12+

---

## 二、部署指南

### 2.1 快速部署（Docker）

#### 步骤 1：克隆项目

```bash
git clone https://github.com/yourname/astock-analytics.git
cd astock-analytics
```

#### 步骤 2：配置环境变量

```bash
# 复制环境变量模板
cp .env.example .env

# 编辑配置文件（重要！）
# Windows: notepad .env
# Linux/Mac: vim .env
```

**必须配置的环境变量：**

```env
# 数据库配置
PG_HOST=localhost
PG_PORT=5432
PG_USER=astock_user
PG_PASSWORD=root  # 请修改
PG_DATABASE=astock

# Tableau配置（可选）
TABLEAU_SERVER_URL=https://your-tableau-server.com
TABLEAU_USERNAME=your_username
TABLEAU_PASSWORD=your_password

# 应用配置
APP_ENV=dev
LOG_LEVEL=INFO
```

#### 步骤 3：启动 Docker 服务

```bash
# 启动核心服务（PostgreSQL + Jupyter）
docker-compose up -d postgres jupyter

# 等待服务就绪（约30秒）
docker-compose ps

# 启动完整服务栈（包含 Spark + Airflow）
docker-compose up -d
```

#### 步骤 4：验证服务状态

```bash
# 检查所有服务状态
docker-compose ps

# 预期输出：
# NAME                 STATUS    PORTS
# astock_postgres      running   0.0.0.0:5432->5432/tcp
# astock_jupyter       running   0.0.0.0:8888->8888/tcp
# astock_spark_master  running   0.0.0.0:8080->8080/tcp
# astock_airflow       running   0.0.0.0:8081->8080/tcp
```

### 2.2 本地开发环境部署

#### 步骤 1：创建虚拟环境

```bash
# Windows
python -m venv venv
venv\Scripts\activate

# Linux/Mac
python3 -m venv venv
source venv/bin/activate
```

#### 步骤 2：安装依赖

```bash
# 安装基础依赖
pip install -r requirements.txt

# 验证安装
python -c "import akshare, baostock, pyspark; print('依赖安装成功')"
```

#### 步骤 3：初始化数据库

```bash
# 仅 PostgreSQL 可用时
make init-db

# 或手动执行
psql -U astock_user -d astock -f sql/init/create_tables.sql
```

### 2.3 生产环境部署

#### 步骤 1：构建生产镜像

```bash
docker build -t astock-analytics:prod .
```

#### 步骤 2：推送到镜像仓库

```bash
docker tag astock-analytics:prod your-registry.com/astock-analytics:latest
docker push your-registry.com/astock-analytics:latest
```

#### 步骤 3：生产环境配置

创建 `docker-compose.prod.yml`:

```yaml
version: '3.8'
services:
  postgres:
    environment:
      POSTGRES_PASSWORD: ${PG_PASSWORD}
    volumes:
      - postgres_data_prod:/var/lib/postgresql/data
    deploy:
      resources:
        limits:
          memory: 8G
```

---

## 三、实施指南

### 3.1 数据采集实施

#### 3.1.1 采集股票列表

```bash
python src/main.py --mode ingest --date 2024-01-15
```

#### 3.1.2 采集历史行情

```python
from src.ingestion.fetch_akshare import AStockDataFetcher

fetcher = AStockDataFetcher(
    start_date='2020-01-01',
    end_date='2024-01-15'
)

# 获取股票列表
stock_list = fetcher.fetch_stock_list()
print(f"共 {len(stock_list)} 支股票")

# 获取单只股票行情
df_price = fetcher.fetch_daily_price_baostock('000001')
print(df_price.head())
```

#### 3.1.3 批量采集（生产模式）

```python
from src.ingestion.pipeline import run_daily_ingestion

# 采集指定日期的全量数据
run_daily_ingestion('2024-01-15')
```

### 3.2 数据仓库构建

#### 3.2.1 DWD 层清洗

```bash
# 使用 PySpark 清洗数据
spark-submit \
    --master local[*] \
    --executor-memory 4g \
    src/bigdata/dwd_transform.py \
    --date 2024-01-15
```

#### 3.2.2 DWS 层指标计算

```bash
# 使用 Hive SQL 计算技术指标
hive -hiveconf trade_date=2024-01-15 \
     -f sql/dws/dws_technical_indicators.sql
```

#### 3.2.3 ADS 层宽表构建

```bash
# 构建因子宽表
hive -hiveconf trade_date=2024-01-15 \
     -f sql/ads/ads_stock_factor_wide_table.sql
```

### 3.3 机器学习模型训练

#### 3.3.1 特征工程

```python
from src.ml.feature_engineering import FeatureEngineer
import pandas as pd
from sqlalchemy import create_engine

# 连接数据库
engine = create_engine('postgresql://astock_user:pwd@localhost:5432/astock')

# 加载数据
df = pd.read_sql("""
    SELECT * FROM ads.ads_stock_factor_wide
    WHERE trade_date >= '2020-01-01'
""", engine)

# 构建特征
fe = FeatureEngineer()
X, y, feature_names = fe.build_feature_matrix(df)
print(f"特征矩阵: {X.shape}, 标签分布: {y.mean():.2%}")
```

#### 3.3.2 模型训练

```python
from src.ml.model_train import AStockModelTrainer

# 训练模型
trainer = AStockModelTrainer(n_splits=5)
trainer.train_all(X, y)

# 保存模型
trainer.save("models/")

# 查看最优模型
print(f"最优模型: {trainer.best_model_name}")
print(f"AUC: {trainer.results[trainer.best_model_name]['auc_mean']:.4f}")
```

#### 3.3.3 模型评估

```python
# 特征重要性
fi = trainer.get_feature_importance(feature_names)
print(fi.head(10))

# 绘制特征重要性图
import matplotlib.pyplot as plt
fi.head(20).plot(kind='barh', x='feature', y='importance')
plt.title('Top 20 特征重要性')
plt.show()
```

### 3.4 策略回测

```python
from src.ml.backtest import SimpleBacktester

# 准备预测数据
df_pred = pd.read_sql("""
    SELECT trade_date, code, pred_prob, future_5d_return
    FROM ads.ads_stock_prediction p
    JOIN ads.ads_stock_factor_wide f
        ON p.code = f.code AND p.trade_date = f.trade_date
""", engine)

# 运行回测
backtester = SimpleBacktester(top_n=20, hold_days=5, commission=0.001)
result = backtester.run(df_pred)
metrics = backtester.calc_performance(result)

print("策略绩效:")
for k, v in metrics.items():
    print(f"  {k}: {v:.4f}")
```

---

## 四、测试指南

### 4.1 运行单元测试

#### 全部测试

```bash
# 运行所有测试
pytest tests/ -v

# 详细输出
pytest tests/ -v --tb=long
```

#### 分类测试

```bash
# 测试特征工程
pytest tests/test_feature_engineering.py -v

# 测试回测框架
pytest tests/test_backtest.py -v

# 测试数据质量
pytest tests/test_data_quality.py -v

# 测试工具函数
pytest tests/test_utils.py -v
```

### 4.2 测试覆盖率

```bash
# 生成覆盖率报告
pytest tests/ --cov=src --cov-report=html --cov-report=term

# 查看报告
# Windows
start htmlcov/index.html

# Linux/Mac
open htmlcov/index.html
```

### 4.3 代码质量检查

```bash
# 格式化代码
black src/ tests/ dags/ --line-length 100

# Lint 检查
ruff check src/ tests/ dags/

# 类型检查
mypy src/ --ignore-missing-imports

# 完整检查
make lint
```

### 4.4 集成测试

```bash
# 启动测试数据库
docker-compose up -d postgres

# 等待数据库就绪
sleep 10

# 运行集成测试
pytest tests/ -v --env=test
```

---

## 五、使用说明

### 5.1 命令行使用

#### 主程序入口

```bash
python src/main.py [OPTIONS]

选项:
  --date DATE         交易日期 (默认: 今天)
  --mode MODE         运行模式: full|ingest|train|predict|tableau
  --help              显示帮助信息
```

#### 运行模式说明

| 模式 | 功能 | 示例 |
|------|------|------|
| full | 完整链路运行 | `python src/main.py --mode full --date 2024-01-15` |
| ingest | 仅数据采集 | `python src/main.py --mode ingest --date 2024-01-15` |
| train | 仅模型训练 | `python src/main.py --mode train --date 2024-01-15` |
| predict | 仅模型推理 | `python src/main.py --mode predict --date 2024-01-15` |
| tableau | 导出Tableau数据 | `python src/main.py --mode tableau --date 2024-01-15` |

### 5.2 Makefile 命令

```bash
# 安装依赖
make install

# 运行测试
make test

# 代码检查
make lint

# 覆盖率报告
make coverage

# 初始化数据库
make init-db

# 运行数据采集
make run-ingest

# 运行模型训练
make run-train

# 完整运行
make run-full

# 清理临时文件
make clean
```

### 5.3 Jupyter Notebook 使用

#### 启动 Jupyter

```bash
# Docker 方式
docker-compose up -d jupyter

# 本地方式
jupyter lab --notebook-dir=notebooks
```

#### 访问 Notebook

- URL: http://localhost:8888
- Token: `astock_token` (Docker) 或终端显示的 token

#### Notebook 说明

| 文件 | 用途 |
|------|------|
| `01_eda_analysis.ipynb` | 探索性数据分析，数据质量检查 |
| `02_model_analysis.ipynb` | 模型训练、评估、可视化 |

### 5.4 Airflow 调度使用

#### 访问 Airflow UI

- URL: http://localhost:8081
- 用户名: `admin`
- 密码: `admin123`

#### 激活 DAG

```bash
# 命令行激活
docker-compose exec airflow-webserver \
    airflow dags unpause astock_daily_pipeline

# 或在 UI 中点击 "Play" 按钮
```

#### 手动触发 DAG

```bash
docker-compose exec airflow-webserver \
    airflow dags trigger astock_daily_pipeline
```

#### 查看运行日志

```bash
# 查看任务日志
docker-compose exec airflow-webserver \
    airflow tasks logs astock_daily_pipeline ingest_daily_price 2024-01-15
```

### 5.5 Tableau 可视化

#### 连接数据源

1. 打开 Tableau Desktop
2. 连接 -> PostgreSQL
3. 输入连接信息：
   - 服务器: localhost
   - 端口: 5432
   - 数据库: astock
   - 用户名: astock_user
   - 密码: (您的密码)

#### 创建看板

参考 `tableau/calculated_fields.md` 创建计算字段。

#### 发布到 Tableau Server

```python
from tableau.datasource_config import TableauDataSourceManager

manager = TableauDataSourceManager(
    server_url='https://your-tableau-server.com',
    username='your_username',
    password='your_password'
)

manager.publish_datasource('path/to/your.tds', 'AStock')
```

---

## 六、常见问题

### 6.1 数据库连接问题

**问题**: `psycopg2.OperationalError: could not connect to server`

**解决方案**:
```bash
# 检查 PostgreSQL 是否运行
docker-compose ps postgres

# 检查端口是否被占用
netstat -ano | findstr :5432  # Windows
lsof -i :5432                  # Linux/Mac

# 重启服务
docker-compose restart postgres
```

### 6.2 内存不足问题

**问题**: `java.lang.OutOfMemoryError: Java heap space`

**解决方案**:
```bash
# 增加 Spark 内存配置
spark-submit \
    --executor-memory 8g \
    --driver-memory 4g \
    ...

# 或修改 docker-compose.yml
environment:
  SPARK_EXECUTOR_MEMORY: 8g
```

### 6.3 baostock 连接超时

**问题**: `baostock login timeout`

**解决方案**:
```python
# 使用重试机制
from src.utils.decorators import retry

@retry(max_retries=3, delay=5, exceptions=(ConnectionError,))
def fetch_with_retry(code):
    return fetcher.fetch_daily_price_baostock(code)
```

### 6.4 Airflow DAG 不显示

**问题**: DAG 文件放入目录后 UI 不显示

**解决方案**:
```bash
# 检查 DAG 语法
python dags/astock_daily_pipeline.py

# 刷新 DAG
docker-compose exec airflow-scheduler \
    airflow dags reserialize
```

### 6.5 模型训练过拟合

**问题**: 训练集 AUC 高但测试集 AUC 低

**解决方案**:
1. 检查数据泄露（确保使用 TimeSeriesSplit）
2. 增加正则化
3. 减少特征数量
4. 增加训练数据量

---

## 附录

### A. 服务端口汇总

| 服务 | 端口 | 用途 |
|------|------|------|
| PostgreSQL | 5432 | 数据库 |
| Jupyter | 8888 | Notebook |
| Spark Master | 8080 | Spark UI |
| Airflow | 8081 | 调度UI |
| HDFS NameNode | 9870 | HDFS UI |
| Redis | 6379 | 缓存 |

### B. 目录结构说明

```
astock-analytics/
├── config/          # 配置文件
├── src/             # 源代码
│   ├── ingestion/   # 数据采集
│   ├── bigdata/     # 大数据处理
│   ├── quality/     # 数据质量
│   ├── ml/          # 机器学习
│   ├── analysis/    # 分析报告
│   └── utils/       # 工具函数
├── sql/             # SQL 脚本
├── dags/            # Airflow DAG
├── dbt_project/     # dbt 项目
├── notebooks/       # Jupyter Notebook
├── tableau/         # Tableau 配置
├── tests/           # 测试文件
├── docs/            # 文档
├── models/          # 模型文件
├── reports/         # 报告输出
└── logs/            # 日志文件
```

### C. 技术支持

- 项目地址: https://github.com/yourname/astock-analytics
- 问题反馈: https://github.com/yourname/astock-analytics/issues
- 文档更新: 2024年

---

> **免责声明**: 本项目仅供技术学习与作品展示，不构成任何投资建议。使用本项目进行投资决策造成的损失，开发者不承担任何责任。