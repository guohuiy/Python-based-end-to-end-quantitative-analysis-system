
# Tableau 看板创建示例

## 看板1: 大盘行情概览

### 1.1 行业涨跌热力图
1. 将 sw_industry_level1 拖到"行"
2. 将 avg_pct_chg 拖到"颜色"
3. 将 stock_count 拖到"大小"
4. 将 total_amount_yi 拖到"标签"

### 1.2 成交额趋势图
1. 将 trade_date 拖到"列"（设置为日期）
2. 将 total_amount_yi 拖到"行"
3. 选择"条形图"

### 1.3 市场情绪指标
1. 创建计算字段: [up_count] / ([up_count] + [down_count])
2. 将结果拖到仪表板

## 看板2: 个股技术分析

### 2.1 K线图
1. 将 trade_date 拖到"列"
2. 将 close 拖到"行"
3. 选择"线图"
4. 添加 open, high, low 字段

### 2.2 移动平均线
1. 创建计算字段: MA5 = AVG([close]) OVER (ORDER BY [trade_date] ROWS 4 PRECEDING)
2. 将 MA5 拖到"行"，与 close 一起显示

### 2.3 技术指标
1. 将 rsi_14 拖到"行"
2. 设置参考线: 30 (超卖), 70 (超买)

## 看板3: 估值分析

### 3.1 PE/PB 散点图
1. 将 pe_ttm 拖到"列"
2. 将 pb 拖到"行"
3. 将 stock_name 拖到"标签"
4. 将 roe 拖到"颜色"

### 3.2 估值分位数
1. 创建计算字段: RANK([pe_ttm]) / SIZE()
2. 将结果拖到"行"
3. 选择"条形图"

## 看板4: ML 选股结果

### 4.1 预测概率分布
1. 将 pred_prob 拖到"列"
2. 选择"直方图"

### 4.2 推荐股票列表
1. 将 code 拖到"行"
2. 将 pred_prob 拖到"列"
3. 按 pred_prob 降序排列

### 4.3 回测绩效
1. 将 trade_date 拖到"列"
2. 将 cumulative_return 拖到"行"
3. 选择"线图"
