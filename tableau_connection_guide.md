
# Tableau 连接 PostgreSQL 数据库指南

## 连接信息
- **服务器**: localhost
- **端口**: 5432
- **数据库**: astock
- **用户名**: astock_user
- **密码**: astock_pass

## 连接步骤

### 步骤1: 打开Tableau Desktop
1. 启动 Tableau Desktop
2. 点击 "连接" -> "到服务器" -> "PostgreSQL"

### 步骤2: 配置连接
1. 服务器: localhost
2. 端口: 5432
3. 数据库: astock
4. 用户名: astock_user
5. 密码: astock_pass
6. 点击 "登录"

### 步骤3: 选择数据表
连接成功后，您将看到以下数据表：
- ods.ods_stock_daily_price (原始行情数据)
- dwd.dwd_stock_info (股票基本信息)
- dws.dws_stock_technical_indicator (技术指标)
- ads.ads_stock_factor_wide (因子宽表)
- ads.ads_stock_prediction (预测结果)

### 步骤4: 创建数据源
1. 双击 ads.ads_stock_factor_wide 表
2. 点击 "新建工作表"
3. 开始创建可视化

## 推荐的可视化看板

### 看板1: 大盘行情概览
- 使用 ads.ads_stock_factor_wide 表
- 创建行业涨跌热力图
- 添加成交额柱状图
- 显示市场情绪指标

### 看板2: 个股技术分析
- 使用 ads.ads_stock_factor_wide 表
- 创建 K 线图（需要添加日期维度）
- 添加移动平均线
- 显示技术指标（RSI、MACD等）

### 看板3: 估值分析
- 使用 ads.ads_stock_factor_wide 表
- 创建 PE/PB 散点图
- 添加 ROE 筛选器
- 显示估值分位数

### 看板4: ML 选股结果
- 使用 ads.ads_stock_prediction 表
- 创建预测概率分布图
- 添加回测绩效图表
- 显示推荐股票列表

## 自定义计算字段
参考 tableau/calculated_fields.md 文件中的计算字段公式
