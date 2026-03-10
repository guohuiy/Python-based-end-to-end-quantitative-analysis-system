# A股智能数据分析平台 - 快速入门指南

> 本指南帮助您在 10 分钟内快速运行项目，体验核心功能。

---

## 一、前置准备（5分钟）

### 1.1 获取项目

```bash
# 克隆项目
git clone https://github.com/yourname/astock-analytics.git
cd astock-analytics
```

### 1.2 安装依赖

```bash
# 创建虚拟环境（推荐）
python -m venv venv

# 激活虚拟环境
# Windows:
venv\Scripts\activate
# Linux/Mac:
source venv/bin/activate

# 安装依赖
pip install -r requirements.txt
```

### 1.3 配置环境

```bash
# 复制配置模板
cp .env.example .env

# 编辑 .env 文件，修改数据库密码（必须）
# PG_PASSWORD=your_password_here
```

---

## 二、快速启动（3分钟）

### 方式一：Docker 启动（推荐）

```bash
# 启动 PostgreSQL 数据库
docker-compose up -d postgres

# 等待数据库就绪（约10秒）
timeout 10

# 验证服务
docker-compose ps
```

### 方式二：本地数据库

确保本地已安装 PostgreSQL 15+，并创建数据库：

```sql
CREATE DATABASE astock;
CREATE USER astock_user WITH PASSWORD 'your_password';
GRANT ALL PRIVILEGES ON DATABASE astock TO astock_user;
```

---

## 三、初始化数据库（1分钟）

```bash
# 初始化表结构
make init-db

# 或手动执行
psql -U astock_user -d astock -f sql/init/create_tables.sql
```

---

## 四、运行测试（1分钟）

```bash
# 运行所有测试
pytest tests/ -v

# 预期输出：18 个测试全部通过
# ========== 18 passed in 5.23s ==========
```

---

## 五、体验核心功能

### 5.1 数据采集示例

```python
# Python 交互式运行
python

>>> from src.ingestion.fetch_akshare import AStockDataFetcher
>>> fetcher = AStockDataFetcher('2024-01-01', '2024-01-15')
>>> 
>>> # 获取股票列表
>>> stock_list = fetcher.fetch_stock_list()
>>> print(f"A股股票数量: {len(stock_list)}")
>>> print(stock_list.head())
>>> 
>>> # 获取单只股票行情
>>> df = fetcher.fetch_daily_price_baostock('000001')
>>> print(df.head())
```

### 5.2 特征工程示例

```python
>>> from src.ml.feature_engineering import FeatureEngineer
>>> import pandas as pd
>>> 
>>> # 创建示例数据
>>> import numpy as np
>>> np.random.seed(42)
>>> df = pd.DataFrame({
...     'code': ['000001'] * 100,
...     'trade_date': pd.date_range('2023-01-01', periods=100),
...     'close': 10 + np.cumsum(np.random.randn(100) * 0.1),
...     'volume': np.random.randint(1e6, 1e8, 100),
...     'pe_ttm': np.random.uniform(10, 50, 100),
...     'sw_industry_level1': '金融'
... })
>>> 
>>> fe = FeatureEngineer()
>>> df = fe.add_momentum_features(df)
>>> print(df[['trade_date', 'close', 'momentum_5d', 'momentum_10d']].head())
```

### 5.3 模型训练示例

```python
>>> from src.ml.model_train import AStockModelTrainer
>>> from sklearn.datasets import make_classification
>>> 
>>> # 创建示例数据
>>> X, y = make_classification(n_samples=1000, n_features=20, 
...                            random_state=42)
>>> 
>>> # 训练模型
>>> trainer = AStockModelTrainer(n_splits=3)
>>> trainer.train_all(X, y)
>>> 
>>> # 查看结果
>>> print(f"最优模型: {trainer.best_model_name}")
>>> print(f"AUC: {trainer.results[trainer.best_model_name]['auc_mean']:.4f}")
```

### 5.4 回测示例

```python
>>> from src.ml.backtest import SimpleBacktester
>>> import numpy as np
>>> 
>>> # 创建示例预测数据
>>> dates = pd.date_range('2023-01-01', periods=20, freq='5B')
>>> codes = [f'{i:06d}' for i in range(1, 51)]
>>> df_pred = pd.DataFrame([
...     {'trade_date': d, 'code': c, 
...      'pred_prob': np.random.uniform(0.3, 0.7),
...      'future_5d_return': np.random.randn() * 0.03}
...     for d in dates for c in codes
... ])
>>> 
>>> # 运行回测
>>> bt = SimpleBacktester(top_n=10, hold_days=5)
>>> result = bt.run(df_pred)
>>> metrics = bt.calc_performance(result)
>>> 
>>> print("回测绩效:")
>>> for k, v in metrics.items():
...     print(f"  {k}: {v:.4f}")
```

---

## 六、运行完整链路

### 6.1 数据采集

```bash
python src/main.py --mode ingest --date 2024-01-15
```

### 6.2 模型训练

```bash
python src/main.py --mode train --date 2024-01-15
```

### 6.3 完整运行

```bash
python src/main.py --mode full --date 2024-01-15
```

---

## 七、启动可视化

### 7.1 Jupyter Notebook

```bash
# 启动 Jupyter
jupyter lab --notebook-dir=notebooks

# 访问 http://localhost:8888
# 运行 notebooks/01_eda_analysis.ipynb 进行数据探索
```

### 7.2 Airflow 调度（可选）

```bash
# 启动 Airflow
docker-compose up -d airflow-webserver airflow-scheduler

# 访问 http://localhost:8081
# 用户名: admin, 密码: admin123
```

---

## 八、下一步

1. 📖 阅读 [完整部署指南](deployment_guide.md)
2. 📊 查看 [技术要点说明](technical_highlights.md)
3. 🔧 修改配置文件适应您的环境
4. 📈 连接您的 Tableau 进行可视化

---

## 常见问题

**Q: 依赖安装失败？**
```bash
# 尝试使用国内镜像
pip install -r requirements.txt -i https://pypi.tuna.tsinghua.edu.cn/simple
```

**Q: 数据库连接失败？**
```bash
# 检查 PostgreSQL 是否运行
docker-compose ps postgres

# 检查 .env 配置是否正确
cat .env | grep PG_
```

**Q: 测试失败？**
```bash
# 检查 Python 版本
python --version  # 需要 3.11+

# 重新安装依赖
pip install -r requirements.txt --force-reinstall
```

---

> 🎉 恭喜！您已成功运行 A股智能数据分析平台。如有问题，请查看完整文档或提交 Issue。