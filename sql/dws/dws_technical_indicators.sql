-- DWS 层：计算技术指标（MA5/MA10/MA20/MA60）
-- 使用 PostgreSQL 窗口函数

INSERT INTO dws.dws_stock_technical_indicator (
    code, trade_date, close, pct_chg,
    ma5, ma10, ma20, ma60,
    vol_ma5, boll_upper, boll_lower, rsi_14
)
SELECT
    code,
    trade_date,
    close,
    pct_chg,
    -- 移动平均线
    ROUND(AVG(close) OVER (
        PARTITION BY code
        ORDER BY trade_date
        ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
    ), 4) AS ma5,
    ROUND(AVG(close) OVER (
        PARTITION BY code
        ORDER BY trade_date
        ROWS BETWEEN 9 PRECEDING AND CURRENT ROW
    ), 4) AS ma10,
    ROUND(AVG(close) OVER (
        PARTITION BY code
        ORDER BY trade_date
        ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
    ), 4) AS ma20,
    ROUND(AVG(close) OVER (
        PARTITION BY code
        ORDER BY trade_date
        ROWS BETWEEN 59 PRECEDING AND CURRENT ROW
    ), 4) AS ma60,
    -- 成交量移动平均
    ROUND(AVG(volume) OVER (
        PARTITION BY code
        ORDER BY trade_date
        ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
    ), 2) AS vol_ma5,
    -- 布林带上下轨
    ROUND(AVG(close) OVER (
        PARTITION BY code
        ORDER BY trade_date
        ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
    ) + 2 * STDDEV_POP(close) OVER (
        PARTITION BY code
        ORDER BY trade_date
        ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
    ), 4) AS boll_upper,
    ROUND(AVG(close) OVER (
        PARTITION BY code
        ORDER BY trade_date
        ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
    ) - 2 * STDDEV_POP(close) OVER (
        PARTITION BY code
        ORDER BY trade_date
        ROWS BETWEEN 19 PRECEDING AND CURRENT ROW
    ), 4) AS boll_lower,
    -- RSI (14日) 需要在应用层计算，此处置空
    NULL AS rsi_14,
    NOW() AS etl_time
FROM dwd.dwd_stock_daily_price
WHERE trade_date >= :start_date
ON CONFLICT (code, trade_date) DO UPDATE SET
    close = EXCLUDED.close,
    pct_chg = EXCLUDED.pct_chg,
    ma5 = EXCLUDED.ma5,
    ma10 = EXCLUDED.ma10,
    ma20 = EXCLUDED.ma20,
    ma60 = EXCLUDED.ma60,
    vol_ma5 = EXCLUDED.vol_ma5,
    boll_upper = EXCLUDED.boll_upper,
    boll_lower = EXCLUDED.boll_lower,
    etl_time = NOW();