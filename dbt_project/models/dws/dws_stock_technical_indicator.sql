{{
  config(
    materialized = 'incremental',
    unique_key   = ['code', 'trade_date'],
    on_schema_change = 'sync_all_columns'
  )
}}

WITH base AS (
    SELECT
        code,
        trade_date,
        open,
        high,
        low,
        close,
        volume,
        amount,
        pct_chg
    FROM {{ ref('dwd_stock_daily_price') }}
    {% if is_incremental() %}
        -- 增量模式：只处理最近 lookback_days 天，保证滑动窗口正确
        WHERE trade_date >= (
            SELECT MAX(trade_date) - INTERVAL '{{ var("lookback_days") }} days'
            FROM {{ this }}
        )
    {% endif %}
),
with_indicators AS (
    SELECT
        code,
        trade_date,
        close,
        volume,
        pct_chg,
        -- 移动平均线
        ROUND(AVG(close) OVER (
            PARTITION BY code ORDER BY trade_date
            ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
        ), 4) AS ma5,
        ROUND(AVG(close) OVER (
            PARTITION BY code ORDER BY trade_date
            ROWS BETWEEN 9 PRECEDING AND CURRENT ROW
        ), 4) AS ma10,
        ROUND(AVG(close) OVER (
            PARTITION BY code ORDER BY trade_date
            ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
        ), 4) AS ma20,
        ROUND(AVG(close) OVER (
            PARTITION BY code ORDER BY trade_date
            ROWS BETWEEN 59 PRECEDING AND CURRENT ROW
        ), 4) AS ma60,
        -- 成交量均线
        ROUND(AVG(volume) OVER (
            PARTITION BY code ORDER BY trade_date
            ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
        ), 2) AS vol_ma5,
        -- 布林带
        ROUND(AVG(close) OVER (
            PARTITION BY code ORDER BY trade_date
            ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
        ) + 2 * STDDEV_POP(close) OVER (
            PARTITION BY code ORDER BY trade_date
            ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
        ), 4) AS boll_upper,
        ROUND(AVG(close) OVER (
            PARTITION BY code ORDER BY trade_date
            ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
        ) - 2 * STDDEV_POP(close) OVER (
            PARTITION BY code ORDER BY trade_date
            ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
        ), 4) AS boll_lower,
        -- 价格偏离度
        ROUND((close - AVG(close) OVER (
            PARTITION BY code ORDER BY trade_date
            ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
        )) / NULLIF(AVG(close) OVER (
            PARTITION BY code ORDER BY trade_date
            ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
        ), 0), 6) AS price_deviation_ma20,
        -- 成交量比（量比）
        ROUND(volume / NULLIF(AVG(volume) OVER (
            PARTITION BY code ORDER BY trade_date
            ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
        ), 0), 4) AS volume_ratio,
        -- 历史波动率（20日）
        ROUND(STDDEV_POP(pct_chg) OVER (
            PARTITION BY code ORDER BY trade_date
            ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
        ), 6) AS hist_volatility_20d,
        NOW() AS etl_time
    FROM base
)
SELECT * FROM with_indicators