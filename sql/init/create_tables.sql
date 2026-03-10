-- ============================================================
-- A股数据平台 PostgreSQL 表结构初始化脚本
-- 分层：ODS / DWD / DWS / ADS
-- ============================================================

-- 创建 Schema
CREATE SCHEMA IF NOT EXISTS ods;
CREATE SCHEMA IF NOT EXISTS dwd;
CREATE SCHEMA IF NOT EXISTS dws;
CREATE SCHEMA IF NOT EXISTS ads;

-- ── ODS 层：原始贴源表 ──────────────────────────────────────

CREATE TABLE IF NOT EXISTS ods.ods_stock_daily_price (
    id            BIGSERIAL PRIMARY KEY,
    code          VARCHAR(10)    NOT NULL,
    trade_date    DATE           NOT NULL,
    open          NUMERIC(12, 4),
    high          NUMERIC(12, 4),
    low           NUMERIC(12, 4),
    close         NUMERIC(12, 4),
    volume        BIGINT,
    amount        NUMERIC(20, 4),
    turn          NUMERIC(10, 6),  -- 换手率
    pct_chg       NUMERIC(10, 6),  -- 涨跌幅
    source        VARCHAR(20)    DEFAULT 'baostock',
    fetch_time    TIMESTAMP      DEFAULT NOW(),
    dt            DATE           NOT NULL    -- 数据分区日期
);

CREATE INDEX IF NOT EXISTS idx_ods_price_code_date 
    ON ods.ods_stock_daily_price(code, trade_date);

CREATE TABLE IF NOT EXISTS ods.ods_stock_financial (
    id              BIGSERIAL PRIMARY KEY,
    code            VARCHAR(10)   NOT NULL,
    report_period   VARCHAR(10)   NOT NULL,  -- 如 2023Q3
    pe_ttm          NUMERIC(12,4),
    pb              NUMERIC(12,4),
    ps_ttm          NUMERIC(12,4),
    roe             NUMERIC(12,4),
    revenue         NUMERIC(20,4),
    net_profit      NUMERIC(20,4),
    total_assets    NUMERIC(20,4),
    total_equity    NUMERIC(20,4),
    source          VARCHAR(20)   DEFAULT 'akshare',
    fetch_time      TIMESTAMP     DEFAULT NOW(),
    dt              DATE          NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_ods_finance_code_period 
    ON ods.ods_stock_financial(code, report_period);

CREATE TABLE IF NOT EXISTS ods.ods_fund_holding (
    id               BIGSERIAL PRIMARY KEY,
    fund_code        VARCHAR(20)   NOT NULL,
    fund_name        VARCHAR(100),
    report_period    VARCHAR(10)   NOT NULL,
    stock_code       VARCHAR(10)   NOT NULL,
    stock_name       VARCHAR(50),
    hold_shares      BIGINT,
    hold_market_value NUMERIC(20,4),
    hold_ratio       NUMERIC(10,6),
    change_shares    BIGINT,
    fetch_time       TIMESTAMP     DEFAULT NOW(),
    dt               DATE          NOT NULL
);

-- ── DWD 层：清洗明细表 ──────────────────────────────────────

CREATE TABLE IF NOT EXISTS dwd.dwd_stock_daily_price (
    code            VARCHAR(10)    NOT NULL,
    trade_date      DATE           NOT NULL,
    open            NUMERIC(12,4)  NOT NULL,
    high            NUMERIC(12,4)  NOT NULL,
    low             NUMERIC(12,4)  NOT NULL,
    close           NUMERIC(12,4)  NOT NULL,
    volume          BIGINT         NOT NULL,
    amount          NUMERIC(20,4),
    turn            NUMERIC(10,6),
    pct_chg         NUMERIC(10,6),
    market          VARCHAR(10),   -- 上交所 / 深交所
    is_st           BOOLEAN        DEFAULT FALSE,
    is_suspended    BOOLEAN        DEFAULT FALSE,
    etl_time        TIMESTAMP      DEFAULT NOW(),
    PRIMARY KEY (code, trade_date)
);

CREATE TABLE IF NOT EXISTS dwd.dwd_stock_info (
    code              VARCHAR(10)  PRIMARY KEY,
    stock_name        VARCHAR(50)  NOT NULL,
    list_date         DATE,
    delist_date       DATE,
    total_shares      BIGINT,
    float_shares      BIGINT,
    market            VARCHAR(10),
    is_active         BOOLEAN      DEFAULT TRUE,
    etl_time          TIMESTAMP    DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS dwd.dwd_stock_financial (
    code                  VARCHAR(10)   NOT NULL,
    report_period         VARCHAR(10)   NOT NULL,
    pe_ttm                NUMERIC(12,4),
    pb                    NUMERIC(12,4),
    roe                   NUMERIC(12,4),
    gross_profit_margin   NUMERIC(10,6),
    revenue               NUMERIC(20,4),
    net_profit            NUMERIC(20,4),
    revenue_yoy           NUMERIC(10,6),
    net_profit_yoy        NUMERIC(10,6),
    debt_to_asset_ratio   NUMERIC(10,6),
    current_ratio         NUMERIC(10,6),
    etl_time              TIMESTAMP     DEFAULT NOW(),
    PRIMARY KEY (code, report_period)
);

CREATE TABLE IF NOT EXISTS dwd.dwd_industry_info (
    code                  VARCHAR(10)  NOT NULL,
    sw_industry_level1    VARCHAR(50),
    sw_industry_level2    VARCHAR(50),
    sw_industry_level3    VARCHAR(50),
    update_date           DATE,
    etl_time              TIMESTAMP    DEFAULT NOW(),
    PRIMARY KEY (code)
);

-- ── DWS 层：汇总宽表 ────────────────────────────────────────

CREATE TABLE IF NOT EXISTS dws.dws_stock_technical_indicator (
    code            VARCHAR(10)   NOT NULL,
    trade_date      DATE          NOT NULL,
    close           NUMERIC(12,4),
    pct_chg         NUMERIC(10,6),
    ma5             NUMERIC(12,4),
    ma10            NUMERIC(12,4),
    ma20            NUMERIC(12,4),
    ma60            NUMERIC(12,4),
    vol_ma5         NUMERIC(20,4),
    boll_upper      NUMERIC(12,4),
    boll_lower      NUMERIC(12,4),
    rsi_14          NUMERIC(10,6),
    etl_time        TIMESTAMP     DEFAULT NOW(),
    PRIMARY KEY (code, trade_date)
);

CREATE TABLE IF NOT EXISTS dws.dws_fund_holding_agg (
    code              VARCHAR(10)   NOT NULL,
    trade_date        DATE          NOT NULL,
    fund_hold_ratio   NUMERIC(10,6),
    fund_hold_count   INTEGER,
    fund_hold_value   NUMERIC(20,4),
    qoq_change_ratio  NUMERIC(10,6),  -- 环比变化
    etl_time          TIMESTAMP     DEFAULT NOW(),
    PRIMARY KEY (code, trade_date)
);

-- ── ADS 层：应用数据表 ──────────────────────────────────────

CREATE TABLE IF NOT EXISTS ads.ads_stock_factor_wide (
    code                    VARCHAR(10)   NOT NULL,
    trade_date              DATE          NOT NULL,
    close                   NUMERIC(12,4),
    pct_chg                 NUMERIC(10,6),
    -- 技术因子
    ma5                     NUMERIC(12,4),
    ma10                    NUMERIC(12,4),
    ma20                    NUMERIC(12,4),
    ma60                    NUMERIC(12,4),
    boll_upper              NUMERIC(12,4),
    boll_lower              NUMERIC(12,4),
    price_deviation_ma20    NUMERIC(10,6),
    boll_position           NUMERIC(10,6),
    rsi_14                  NUMERIC(10,6),
    vol_ma5                 NUMERIC(20,4),
    -- 财务因子
    pe_ttm                  NUMERIC(12,4),
    pb                      NUMERIC(12,4),
    roe                     NUMERIC(12,4),
    gross_profit_margin     NUMERIC(10,6),
    revenue_yoy             NUMERIC(10,6),
    net_profit_yoy          NUMERIC(10,6),
    debt_to_asset_ratio     NUMERIC(10,6),
    current_ratio           NUMERIC(10,6),
    -- 资金因子
    fund_hold_ratio         NUMERIC(10,6),
    fund_hold_count         INTEGER,
    -- 行业与市值
    sw_industry_level1      VARCHAR(50),
    sw_industry_level2      VARCHAR(50),
    market_cap              NUMERIC(20,4),
    market_cap_level        VARCHAR(10),
    -- 标签
    future_5d_return        NUMERIC(10,6),
    label_5d_up             SMALLINT,
    etl_time                TIMESTAMP     DEFAULT NOW(),
    PRIMARY KEY (code, trade_date)
);

CREATE TABLE IF NOT EXISTS ads.ads_stock_prediction (
    code            VARCHAR(10)   NOT NULL,
    trade_date      DATE          NOT NULL,
    pred_prob       NUMERIC(10,6) NOT NULL,
    pred_label      SMALLINT      NOT NULL,
    model_version   VARCHAR(50)   DEFAULT 'v1.0',
    create_time     TIMESTAMP     DEFAULT NOW(),
    PRIMARY KEY (code, trade_date)
);

CREATE TABLE IF NOT EXISTS ads.ads_backtest_result (
    trade_date           DATE          NOT NULL PRIMARY KEY,
    avg_return           NUMERIC(10,6),
    net_return           NUMERIC(10,6),
    stock_count          INTEGER,
    cumulative_return    NUMERIC(10,6),
    benchmark_return     NUMERIC(10,6),
    benchmark_cumulative NUMERIC(10,6),
    excess_return        NUMERIC(10,6),
    excess_cumulative    NUMERIC(10,6),
    selected_codes       TEXT,
    create_time          TIMESTAMP     DEFAULT NOW()
);

-- 创建常用查询索引
CREATE INDEX IF NOT EXISTS idx_ads_factor_date  
    ON ads.ads_stock_factor_wide(trade_date);
CREATE INDEX IF NOT EXISTS idx_ads_factor_code  
    ON ads.ads_stock_factor_wide(code);
CREATE INDEX IF NOT EXISTS idx_ads_pred_date    
    ON ads.ads_stock_prediction(trade_date);
CREATE INDEX IF NOT EXISTS idx_ads_pred_prob    
    ON ads.ads_stock_prediction(pred_prob DESC);