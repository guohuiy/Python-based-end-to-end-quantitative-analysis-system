#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
快速Tableau测试脚本（PostgreSQL模式）
专为小白用户设计，使用本地PostgreSQL数据库快速验证Tableau连接和数据
"""

import os
import sys
import subprocess
import psycopg2
import pandas as pd
from pathlib import Path
from psycopg2.extras import execute_values

# 添加项目路径
sys.path.insert(0, '.')

def create_postgresql_connection():
    """创建PostgreSQL数据库连接"""
    try:
        conn = psycopg2.connect(
            host='localhost',
            port=5432,
            database='astock',
            user='astock_user',
            password='astock_pass',
            client_encoding='utf-8',
            connect_timeout=10,
            application_name='astock_tableau_test',
            options='-c statement_timeout=30000 -c lock_timeout=10000 -c idle_in_transaction_session_timeout=60000'
        )
        return conn
    except Exception as e:
        print(f"❌ PostgreSQL连接失败: {e}")
        print("请确保PostgreSQL服务已启动，数据库'astock'已创建")
        print("可以运行以下命令启动Docker服务:")
        print("  docker-compose up -d postgres")
        return None

def create_sample_data():
    """创建示例数据到PostgreSQL数据库"""
    print("1. 创建示例数据到PostgreSQL...")
    
    # 连接PostgreSQL
    conn = create_postgresql_connection()
    if not conn:
        return None
    
    try:
        with conn.cursor() as cur:
            # 创建schema
            cur.execute("CREATE SCHEMA IF NOT EXISTS ads;")
            cur.execute("CREATE SCHEMA IF NOT EXISTS dwd;")
            
            # 创建表结构
            cur.execute("""
                CREATE TABLE IF NOT EXISTS ads.ads_stock_factor_wide (
                    code VARCHAR(10) NOT NULL,
                    trade_date DATE NOT NULL,
                    stock_name VARCHAR(50),
                    close NUMERIC(12,4),
                    pct_chg NUMERIC(10,6),
                    pe_ttm NUMERIC(12,4),
                    pb NUMERIC(12,4),
                    roe NUMERIC(12,4),
                    volume BIGINT,
                    amount NUMERIC(20,4),
                    sw_industry_level1 VARCHAR(50),
                    market_cap_level VARCHAR(10),
                    ma5 NUMERIC(12,4),
                    ma10 NUMERIC(12,4),
                    rsi_14 NUMERIC(10,6),
                    boll_upper NUMERIC(12,4),
                    boll_lower NUMERIC(12,4),
                    fund_hold_ratio NUMERIC(10,6),
                    debt_to_asset_ratio NUMERIC(10,6),
                    current_ratio NUMERIC(10,6),
                    revenue_yoy NUMERIC(10,6),
                    net_profit_yoy NUMERIC(10,6),
                    future_5d_return NUMERIC(10,6),
                    label_5d_up SMALLINT,
                    PRIMARY KEY (code, trade_date)
                )
            """)
            
            cur.execute("""
                CREATE TABLE IF NOT EXISTS ads.ads_stock_prediction (
                    code VARCHAR(10) NOT NULL,
                    trade_date DATE NOT NULL,
                    pred_prob NUMERIC(10,6) NOT NULL,
                    pred_label SMALLINT NOT NULL,
                    model_version VARCHAR(50) DEFAULT 'v1.0',
                    PRIMARY KEY (code, trade_date)
                )
            """)
            
            cur.execute("""
                CREATE TABLE IF NOT EXISTS dwd.dwd_stock_info (
                    code VARCHAR(10) PRIMARY KEY,
                    stock_name VARCHAR(50) NOT NULL,
                    list_date DATE,
                    market VARCHAR(10),
                    is_active BOOLEAN DEFAULT TRUE
                )
            """)
            
            # 插入示例数据
            factor_data = [
                ('000001', '2024-01-15', '平安银行', 10.5, 1.9, 8.5, 1.2, 15.2, 1000000, 10500000, '银行', '大盘', 10.4, 10.3, 55.2, 11.2, 9.8, 0.15, 0.92, 1.2, 0.08, 0.15, 0.035, 1),
                ('000002', '2024-01-15', '万科A', 25.8, 2.3, 12.3, 1.8, 18.5, 800000, 20640000, '房地产', '大盘', 25.7, 25.6, 62.1, 26.8, 24.8, 0.22, 0.78, 1.5, 0.12, 0.18, 0.042, 1),
                ('600000', '2024-01-15', '浦发银行', 8.2, -0.5, 6.8, 0.9, 12.3, 1200000, 9840000, '银行', '大盘', 8.1, 8.0, 45.8, 8.9, 7.5, 0.18, 0.93, 1.1, 0.05, 0.12, -0.012, 0),
                ('600001', '2024-01-15', '华夏银行', 6.5, 0.8, 5.9, 0.8, 11.8, 900000, 5850000, '银行', '大盘', 6.4, 6.3, 52.3, 7.1, 5.9, 0.12, 0.91, 1.3, 0.06, 0.14, 0.018, 1),
                ('000001', '2024-01-14', '平安银行', 10.3, 1.2, 8.4, 1.1, 15.0, 950000, 9885000, '银行', '大盘', 10.2, 10.1, 54.8, 11.1, 9.7, 0.14, 0.92, 1.2, 0.08, 0.15, 0.028, 1),
                ('000002', '2024-01-14', '万科A', 25.6, -0.3, 12.1, 1.7, 18.2, 750000, 19200000, '房地产', '大盘', 25.5, 25.4, 61.5, 26.6, 24.6, 0.21, 0.78, 1.5, 0.12, 0.18, -0.008, 0)
            ]
            
            pred_data = [
                ('000001', '2024-01-15', 0.75, 1, 'v1.0'),
                ('000002', '2024-01-15', 0.68, 1, 'v1.0'),
                ('600000', '2024-01-15', 0.45, 0, 'v1.0'),
                ('600001', '2024-01-15', 0.52, 1, 'v1.0')
            ]
            
            stock_info = [
                ('000001', '平安银行', '1991-04-03', '深交所', True),
                ('000002', '万科A', '1991-01-29', '深交所', True),
                ('600000', '浦发银行', '1999-11-10', '上交所', True),
                ('600001', '华夏银行', '2003-09-12', '上交所', True)
            ]
            
            # 批量插入数据
            execute_values(cur, """
                INSERT INTO ads.ads_stock_factor_wide 
                (code, trade_date, stock_name, close, pct_chg, pe_ttm, pb, roe, volume, amount, 
                 sw_industry_level1, market_cap_level, ma5, ma10, rsi_14, boll_upper, boll_lower, 
                 fund_hold_ratio, debt_to_asset_ratio, current_ratio, revenue_yoy, net_profit_yoy, 
                 future_5d_return, label_5d_up)
                VALUES %s
                ON CONFLICT (code, trade_date) DO UPDATE SET
                    stock_name = EXCLUDED.stock_name,
                    close = EXCLUDED.close,
                    pct_chg = EXCLUDED.pct_chg,
                    pe_ttm = EXCLUDED.pe_ttm,
                    pb = EXCLUDED.pb,
                    roe = EXCLUDED.roe,
                    volume = EXCLUDED.volume,
                    amount = EXCLUDED.amount,
                    sw_industry_level1 = EXCLUDED.sw_industry_level1,
                    market_cap_level = EXCLUDED.market_cap_level,
                    ma5 = EXCLUDED.ma5,
                    ma10 = EXCLUDED.ma10,
                    rsi_14 = EXCLUDED.rsi_14,
                    boll_upper = EXCLUDED.boll_upper,
                    boll_lower = EXCLUDED.boll_lower,
                    fund_hold_ratio = EXCLUDED.fund_hold_ratio,
                    debt_to_asset_ratio = EXCLUDED.debt_to_asset_ratio,
                    current_ratio = EXCLUDED.current_ratio,
                    revenue_yoy = EXCLUDED.revenue_yoy,
                    net_profit_yoy = EXCLUDED.net_profit_yoy,
                    future_5d_return = EXCLUDED.future_5d_return,
                    label_5d_up = EXCLUDED.label_5d_up
            """, factor_data)
            
            execute_values(cur, """
                INSERT INTO ads.ads_stock_prediction 
                (code, trade_date, pred_prob, pred_label, model_version)
                VALUES %s
                ON CONFLICT (code, trade_date) DO UPDATE SET
                    pred_prob = EXCLUDED.pred_prob,
                    pred_label = EXCLUDED.pred_label,
                    model_version = EXCLUDED.model_version
            """, pred_data)
            
            execute_values(cur, """
                INSERT INTO dwd.dwd_stock_info 
                (code, stock_name, list_date, market, is_active)
                VALUES %s
                ON CONFLICT (code) DO UPDATE SET
                    stock_name = EXCLUDED.stock_name,
                    list_date = EXCLUDED.list_date,
                    market = EXCLUDED.market,
                    is_active = EXCLUDED.is_active
            """, stock_info)
            
            conn.commit()
            print("✅ 示例数据已创建到PostgreSQL数据库")
            return "PostgreSQL (astock数据库)"
            
    except Exception as e:
        conn.rollback()
        print(f"❌ 数据创建失败: {e}")
        return None
    finally:
        conn.close()

def create_tableau_connection_guide():
    """创建Tableau连接指南"""
    guide_content = """
# Tableau 连接 PostgreSQL 数据库指南（本地测试）

## 连接信息
- **数据库类型**: PostgreSQL
- **服务器**: localhost
- **端口**: 5432
- **数据库**: astock
- **用户名**: astock_user
- **密码**: astock_pass
- **数据源名称**: AStock PostgreSQL 测试数据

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

### 步骤3: 选择数据表
连接成功后，您将看到以下数据表：
- ads.ads_stock_factor_wide (因子宽表 - 推荐)
- ads.ads_stock_prediction (预测结果)
- dwd.dwd_stock_info (股票基本信息)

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
- 显示技术指标（RSI、布林带等）

### 看板3: 估值分析
- 使用 ads.ads_stock_factor_wide 表
- 创建 PE/PB 散点图
- 添加 ROE 筛选器
- 显示估值分位数

### 看板4: ML 选股结果
- 使用 ads.ads_stock_prediction 表
- 创建预测概率分布图
- 添加推荐股票列表
- 显示模型性能

## 自定义计算字段
参考 tableau/calculated_fields.md 文件中的计算字段公式
"""
    
    with open('tableau_connection_guide_postgresql.md', 'w', encoding='utf-8') as f:
        f.write(guide_content)
    
    print("✅ Tableau连接指南已创建: tableau_connection_guide_postgresql.md")

def main():
    print("🎯 Tableau 连接快速测试（PostgreSQL模式）")
    print("=" * 50)
    print("使用PostgreSQL数据库，与生产环境一致")
    print("=" * 50)
    
    # 1. 创建示例数据
    db_info = create_sample_data()
    if not db_info:
        print("❌ 数据创建失败，请检查PostgreSQL服务是否启动")
        return
    
    # 2. 创建连接指南
    create_tableau_connection_guide()
    
    # 3. 输出连接信息
    print("\n4. Tableau 连接信息:")
    print("=" * 50)
    print("数据库类型: PostgreSQL")
    print("服务器: localhost")
    print("端口: 5432")
    print("数据库: astock")
    print("用户名: astock_user")
    print("密码: astock_pass")
    print("=" * 50)
    
    print("\n5. 推荐的测试步骤:")
    print("1) 打开 Tableau Desktop")
    print("2) 连接 -> 到服务器 -> PostgreSQL")
    print("3) 输入连接信息（见上表）")
    print("4) 选择数据表: ads.ads_stock_factor_wide")
    print("5) 开始创建可视化看板")
    
    print("\n6. 可用的数据表:")
    tables = [
        "ads.ads_stock_factor_wide - 因子宽表（推荐）",
        "ads.ads_stock_prediction - 预测结果",
        "dwd.dwd_stock_info - 股票基本信息"
    ]
    
    for table in tables:
        print(f"  - {table}")
    
    print("\n🎉 准备完成！现在可以开始Tableau可视化测试了！")
    print("\n📖 详细指南:")
    print("- 查看: tableau_connection_guide_postgresql.md (PostgreSQL连接说明)")
    print("- 查看: tableau_dashboard_instructions.md (看板创建)")
    print("- 查看: tableau/calculated_fields.md (计算字段)")
    
    print(f"\n📁 数据库: {db_info}")

if __name__ == "__main__":
    main()
