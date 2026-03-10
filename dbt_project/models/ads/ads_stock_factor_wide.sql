{{
  config(
    materialized = 'table',
    post_hook    = ['ANALYZE {{ this }}',
                    'CREATE INDEX IF NOT EXISTS idx_{{ this.name }}_date
                     ON {{ this }} (trade_date)',
                    'CREATE INDEX IF NOT EXISTS idx_{{ this.name }}_code
                     ON {{ this }} (code)']
  )
}}

WITH tech AS (
    SELECT * FROM {{ ref('dws_stock_technical_indicator') }}
),
finance AS (
    -- 财务数据按报告期前向填充（ffill）：
    -- 每个交易日使用最近一期财报数据
    SELECT DISTINCT ON (code, trade_date)
        f.code,
        d.trade_date,
        f.pe_ttm,
        f.pb,
        f.roe,
        f.gross_profit_margin,
        f.revenue_yoy,
        f.net_profit_yoy,
        f.debt_to_asset_ratio,
        f.current_ratio
    FROM {{ ref('dwd_stock_financial') }} f
    JOIN {{ ref('dwd_stock_daily_price') }} d
        ON f.code = d.code
       AND d.trade_date >= f.report_date
    ORDER BY code, trade_date, f.report_date DESC
),
fund AS (
    SELECT * FROM {{ ref('dws_fund_holding_agg') }}
),
info AS (
    SELECT
        s.code,
        s.total_shares,
        s.float_shares,
        i.sw_industry_level1,
        i.sw_industry_level2
    FROM {{ ref('dwd_stock_info') }} s
    LEFT JOIN {{ ref('dwd_industry_info') }} i ON s.code = i.code
),
combined AS (
    SELECT
        t.code,
        t.trade_date,
        t.close,
        t.pct_chg,
        -- 技术指标
        t.ma5,
        t.ma10,
        t.ma20,
        t.ma60,
        t.boll_upper,
        t.boll_lower,
        t.price_deviation_ma20,
        t.vol_ma5,
        t.volume_ratio,
        t.hist_volatility_20d,
        -- 布林带位置（0~1区间）
        ROUND(
            (t.close - t.boll_lower)
            / NULLIF(t.boll_upper - t.boll_lower, 0)
        , 6) AS boll_position,
        -- 财务指标
        f.pe_ttm,
        f.pb,
        f.roe,
        f.gross_profit_margin,
        f.revenue_yoy,
        f.net_profit_yoy,
        f.debt_to_asset_ratio,
        f.current_ratio,
        -- 基金持仓
        COALESCE(fh.fund_hold_ratio,  0) AS fund_hold_ratio,
        COALESCE(fh.fund_hold_count,  0) AS fund_hold_count,
        COALESCE(fh.fund_hold_value,  0) AS fund_hold_value,
        COALESCE(fh.qoq_change_ratio, 0) AS fund_qoq_change,
        -- 行业与市值
        i.sw_industry_level1,
        i.sw_industry_level2,
        ROUND(t.close * i.total_shares, 2) AS market_cap,
        CASE
            WHEN t.close * i.total_shares > 100e9 THEN '大盘股'
            WHEN t.close * i.total_shares > 20e9  THEN '中盘股'
            ELSE '小盘股'
        END AS market_cap_level,
        -- 未来收益标签（目标变量）
        ROUND(
            LEAD(t.close, 5) OVER (
                PARTITION BY t.code ORDER BY t.trade_date
            ) / NULLIF(t.close, 0) - 1
        , 6) AS future_5d_return,
        CASE
            WHEN LEAD(t.close, 5) OVER (
                PARTITION BY t.code ORDER BY t.trade_date
            ) / NULLIF(t.close, 0) - 1 > 0.03
            THEN 1 ELSE 0
        END AS label_5d_up,
        NOW() AS etl_time
    FROM tech t
    LEFT JOIN finance  f  ON t.code = f.code AND t.trade_date = f.trade_date
    LEFT JOIN fund     fh ON t.code = fh.code AND t.trade_date = fh.trade_date
    LEFT JOIN info     i  ON t.code = i.code
    WHERE t.trade_date >= '{{ var("train_start_date") }}'
      AND t.close IS NOT NULL
      AND t.close > 0
)
SELECT * FROM combined
