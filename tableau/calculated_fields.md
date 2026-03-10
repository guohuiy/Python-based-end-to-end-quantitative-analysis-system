## Tableau 自定义计算字段说明

### Dashboard 1 大盘看板

| 计算字段名         | 公式                                                      | 用途           |
|--------------------|-----------------------------------------------------------|----------------|
| 涨跌颜色标记       | IF [avg_pct_chg] > 0 THEN "上涨" ELSE "下跌" END         | 热力图颜色映射 |
| 涨跌幅格式化       | IF [pct_chg] >= 0 THEN "▲ " + STR(ROUND([pct_chg],2))+"%" ELSE "▼ " + STR(ROUND([pct_chg],2))+"%" END | 标签显示 |
| 成交额(亿元)       | [total_amount] / 100000000                                | 坐标轴缩放     |
| 行业涨跌比         | [up_count] / ([up_count] + [down_count])                  | 情绪指标       |

### Dashboard 2 个股分析

| 计算字段名         | 公式                                                      | 用途           |
|--------------------|-----------------------------------------------------------|----------------|
| 均线偏离度         | ([close] - [ma20]) / [ma20]                               | 技术信号判断   |
| 布林带位置         | ([close] - [boll_lower]) / ([boll_upper] - [boll_lower])  | 超买超卖判断   |
| 估值分位           | RANK([pe_ttm]) / SIZE()                                   | 历史估值分位   |
| 财务健康评分       | ([roe]/20)*30 + (1-[debt_to_asset_ratio])*20 + ([revenue_yoy]/0.3)*25 + ([current_ratio]/2)*25 | 综合评分 |

### Dashboard 4 ML 选股

| 计算字段名         | 公式                                                      | 用途           |
|--------------------|-----------------------------------------------------------|----------------|
| 推荐强度           | IF [pred_prob] >= 0.7 THEN "强烈推荐" ELSEIF [pred_prob] >= 0.55 THEN "推荐" ELSE "观望" END | 信号分级 |
| 超额收益           | [net_return] - [benchmark_return]                         | Alpha 计算     |
| 年化收益率         | POWER(1 + [total_return], 252.0/[hold_days]) - 1         | 绩效评估       |
| 最大回撤标记       | IF [cumulative_return] = WINDOW_MIN([cumulative_return]) THEN "最大回撤点" END | 回撤标注 |