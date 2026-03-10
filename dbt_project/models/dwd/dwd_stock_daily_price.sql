{{
  config(
    materialized = 'table',
    post_hook    = [
      'CREATE INDEX IF NOT EXISTS idx_{{ this.name }}_code_date
       ON {{ this }} (code, trade_date)',
      'ANALYZE {{ this }}'
    ]
  )
}}

WITH source AS (
    SELECT
        code,
        trade_date::DATE          AS trade_date,
        open::NUMERIC(12,4)       AS open,
        high::NUMERIC(12,4)       AS high,
        low::NUMERIC(12,4)        AS low,
        close::NUMERIC(12,4)      AS close,
        volume::BIGINT            AS volume,
        amount::NUMERIC(20,4)     AS amount,
        turn::NUMERIC(10,6)       AS turn,
        pct_chg::NUMERIC(10,6)    AS pct_chg,
        source,
        fetch_time
    FROM {{ source('ods', 'ods_stock_daily_price') }}
    WHERE close   IS NOT NULL
      AND volume  IS NOT NULL
      AND close   > 0
      AND volume  > 0
      AND high    >= close
      AND close   >= low
      AND low     > 0
),
deduped AS (
    -- 同一 (code, trade_date) 保留 fetch_time 最新的一条
    SELECT DISTINCT ON (code, trade_date)
        *
    FROM source
    ORDER BY code, trade_date, fetch_time DESC
),
enriched AS (
    SELECT
        d.*,
        CASE
            WHEN d.code LIKE '6%' THEN '上交所'
            WHEN d.code LIKE '688%' THEN '科创板'
            WHEN d.code LIKE '3%' THEN '创业板'
            ELSE '深交所'
        END AS market,
        CASE
            WHEN s.stock_name LIKE '%ST%'
              OR s.stock_name LIKE '%*ST%'
            THEN TRUE
            ELSE FALSE
        END AS is_st,
        COALESCE(s.total_shares, 0)   AS total_shares,
        COALESCE(s.float_shares, 0)   AS float_shares,
        NOW()                          AS etl_time
    FROM deduped d
    LEFT JOIN {{ ref('dwd_stock_info') }} s
        ON d.code = s.code
)
SELECT * FROM enriched