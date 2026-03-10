-- ADS 层：选股因子宽表（行情 + 财务 + 资金 + 技术指标合并）

INSERT INTO ads.ads_stock_factor_wide (
    code, trade_date, close, pct_chg,
    ma5, ma10, ma20, ma60, boll_upper, boll_lower,
    price_deviation_ma20, boll_position, vol_ma5,
    pe_ttm, pb, roe, gross_profit_margin,
    revenue_yoy, net_profit_yoy, debt_to_asset_ratio, current_ratio,
    fund_hold_ratio, fund_hold_count,
    sw_industry_level1, sw_industry_level2,
    market_cap, market_cap_level,
    future_5d_return, label_5d_up
)
SELECT
    t.code,
    t.trade_date,
    t.close,
    t.pct_chg,
    -- 技术指标
    ti.ma5,
    ti.ma10,
    ti.ma20,
    ti.ma60,
    ti.boll_upper,
    ti.boll_lower,
    -- 价格相对位置
    ROUND((t.close - ti.ma20) / NULLIF(ti.ma20, 0) * 100, 4) AS price_deviation_ma20,
    ROUND((t.close - ti.boll_lower) / NULLIF(ti.boll_upper - ti.boll_lower, 0), 4) AS boll_position,
    ti.vol_ma5,
    -- 财务指标
    f.pe_ttm,
    f.pb,
    f.roe,
    f.gross_profit_margin,
    f.revenue_yoy,
    f.net_profit_yoy,
    f.debt_to_asset_ratio,
    f.current_ratio,
    -- 基金持仓（机构持股占比）
    COALESCE(fh.fund_hold_ratio, 0) AS fund_hold_ratio,
    COALESCE(fh.fund_hold_count, 0) AS fund_hold_count,
    -- 行业信息
    ind.sw_industry_level1,
    ind.sw_industry_level2,
    -- 市值分层
    ROUND(t.close * si.total_shares, 2) AS market_cap,
    CASE
        WHEN t.close * si.total_shares > 10000000000 THEN '大盘股'
        WHEN t.close * si.total_shares > 2000000000  THEN '中盘股'
        ELSE '小盘股'
    END AS market_cap_level,
    -- 未来 N 日涨跌标签（机器学习目标变量）
    ROUND(
        LEAD(t.close, 5) OVER (
            PARTITION BY t.code ORDER BY t.trade_date
        ) / NULLIF(t.close, 0) - 1, 6
    ) AS future_5d_return,
    CASE
        WHEN LEAD(t.close, 5) OVER (
            PARTITION BY t.code ORDER BY t.trade_date
        ) / NULLIF(t.close, 0) - 1 > 0.03 THEN 1
        ELSE 0
    END AS label_5d_up,
    NOW() AS etl_time
FROM dwd.dwd_stock_daily_price t
LEFT JOIN dws.dws_stock_technical_indicator ti
    ON t.code = ti.code AND t.trade_date = ti.trade_date
LEFT JOIN dwd.dwd_stock_financial f
    ON t.code = f.code 
LEFT JOIN dws.dws_fund_holding_agg fh
    ON t.code = fh.code AND t.trade_date = fh.trade_date
LEFT JOIN dwd.dwd_stock_info si
    ON t.code = si.code
LEFT JOIN dwd.dwd_industry_info ind
    ON t.code = ind.code
WHERE t.trade_date >= :start_date
ON CONFLICT (code, trade_date) DO UPDATE SET
    close = EXCLUDED.close,
    pct_chg = EXCLUDED.pct_chg,
    ma5 = EXCLUDED.ma5,
    ma10 = EXCLUDED.ma10,
    ma20 = EXCLUDED.ma20,
    ma60 = EXCLUDED.ma60,
    boll_upper = EXCLUDED.boll_upper,
    boll_lower = EXCLUDED.boll_lower,
    pe_ttm = EXCLUDED.pe_ttm,
    pb = EXCLUDED.pb,
    roe = EXCLUDED.roe,
    fund_hold_ratio = EXCLUDED.fund_hold_ratio,
    future_5d_return = EXCLUDED.future_5d_return,
    label_5d_up = EXCLUDED.label_5d_up,
    etl_time = NOW();