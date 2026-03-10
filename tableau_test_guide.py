#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Tableau 交互式可视化看板测试指南
专为小白用户设计的完整测试流程
"""

import os
import sys
import time
import subprocess
import webbrowser
import psycopg2
from pathlib import Path
from psycopg2.extras import execute_values

# 添加项目路径
sys.path.insert(0, '.')

def print_step(step_num, title, description=""):
    """打印步骤标题"""
    print(f"\n{'='*60}")
    print(f"步骤 {step_num}: {title}")
    print(f"{'='*60}")
    if description:
        print(description)
        print("-" * 60)

def check_python_environment():
    """检查Python环境"""
    print_step(1, "检查Python环境")
    
    try:
        # 检查Python版本
        result = subprocess.run(['python', '--version'], 
                              capture_output=True, text=True, timeout=5)
        if result.returncode == 0:
            print(f"✅ Python 版本: {result.stdout.strip()}")
            
            # 检查必要依赖
            try:
                import pandas, psycopg2
                print("✅ 必要依赖包已安装 (pandas, psycopg2)")
                return True
            except ImportError as e:
                print(f"❌ 缺少依赖包: {e}")
                print("正在尝试安装...")
                subprocess.run(['python', '-m', 'pip', 'install', 'pandas', 'psycopg2-binary'], 
                             capture_output=True, text=True, timeout=60)
                return True
        else:
            print("❌ Python 未安装或未配置环境变量")
            print("请安装 Python 3.11+ 并添加到环境变量")
            return False
    except Exception as e:
        print(f"❌ Python 环境检查失败: {e}")
        return False

def create_postgresql_connection():
    """创建PostgreSQL连接"""
    try:
        conn = psycopg2.connect(
            host='localhost',
            port=5432,
            database='astock',
            user='astock_user',
            password='astock_pass'
        )
        return conn
    except psycopg2.Error as e:
        print(f"❌ PostgreSQL连接失败: {e}")
        print("请确保PostgreSQL服务已启动，并且数据库'astock'已创建")
        print("可以运行以下命令启动Docker服务:")
        print("  docker-compose up -d postgres")
        return None

def create_local_database():
    """创建PostgreSQL数据库和示例数据"""
    print_step(2, "创建PostgreSQL数据库和示例数据")
    
    # 连接PostgreSQL
    conn = create_postgresql_connection()
    if not conn:
        return False
    
    try:
        with conn.cursor() as cur:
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
            print("✅ PostgreSQL数据库和示例数据创建成功")
            return True
            
    except Exception as e:
        conn.rollback()
        print(f"❌ 数据创建失败: {e}")
        return False
    finally:
        conn.close()

def check_database_connection():
    """检查PostgreSQL数据库连接"""
    print_step(3, "检查PostgreSQL数据库连接")
    
    conn = create_postgresql_connection()
    if not conn:
        return False
    
    try:
        with conn.cursor() as cur:
            # 检查表是否存在
            cur.execute("""
                SELECT table_name FROM information_schema.tables 
                WHERE table_schema = 'ads' 
                AND table_name IN ('ads_stock_factor_wide', 'ads_stock_prediction')
                UNION
                SELECT table_name FROM information_schema.tables 
                WHERE table_schema = 'dwd' 
                AND table_name = 'dwd_stock_info'
            """)
            tables = [row[0] for row in cur.fetchall()]
            
            expected_tables = ['ads_stock_factor_wide', 'ads_stock_prediction', 'dwd_stock_info']
            
            for table in expected_tables:
                if table in tables:
                    schema = 'ads' if table.startswith('ads_') else 'dwd'
                    cur.execute(f"SELECT COUNT(*) FROM {schema}.{table}")
                    count = cur.fetchone()[0]
                    print(f"✅ {schema}.{table}: {count} 条记录")
                else:
                    print(f"❌ {table}: 表不存在")
                    return False
            
            return True
            
    except Exception as e:
        print(f"❌ 数据库连接检查失败: {e}")
        return False
    finally:
        conn.close()

def create_tableau_connection_guide():
    """创建Tableau连接指南"""
    print_step(5, "创建Tableau连接指南")
    
    guide_content = """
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
"""
    
    with open('tableau_connection_guide.md', 'w', encoding='utf-8') as f:
        f.write(guide_content)
    
    print("✅ Tableau连接指南已创建: tableau_connection_guide.md")
    return True

def create_sample_dashboard_instructions():
    """创建示例看板说明"""
    print_step(6, "创建示例看板说明")
    
    instructions = """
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
"""
    
    with open('tableau_dashboard_instructions.md', 'w', encoding='utf-8') as f:
        f.write(instructions)
    
    print("✅ 看板创建说明已创建: tableau_dashboard_instructions.md")
    return True

def open_jupyter_notebook():
    """打开Jupyter Notebook"""
    print_step(7, "打开Jupyter Notebook")
    
    try:
        # 构建Jupyter URL
        jupyter_url = "http://localhost:8888"
        print(f"Jupyter Notebook 地址: {jupyter_url}")
        print("Token: astock_token")
        
        # 尝试打开浏览器
        try:
            webbrowser.open(jupyter_url)
            print("✅ 已尝试在浏览器中打开 Jupyter")
        except Exception as e:
            print(f"⚠️ 无法自动打开浏览器: {e}")
            print(f"请手动访问: {jupyter_url}")
        
        return True
        
    except Exception as e:
        print(f"❌ 打开Jupyter失败: {e}")
        return False

def main():
    """主函数：执行完整的Tableau测试流程（本地模式）"""
    print("🎯 Tableau 交互式可视化看板测试指南（本地模式）")
    print("专为小白用户设计，一步步指导您完成测试")
    print("\n请确保您已安装以下软件：")
    print("- Python 3.11+")
    print("- Tableau Desktop (或 Tableau Public)")
    print("- pandas, sqlite3 (Python包)")
    
    input("\n按 Enter 键开始测试...")
    
    # 测试流程
    steps = [
        ("检查Python环境", check_python_environment),
        ("创建本地数据库", create_local_database),
        ("检查数据库连接", check_database_connection),
        ("创建连接指南", create_tableau_connection_guide),
        ("创建看板说明", create_sample_dashboard_instructions),
    ]
    
    results = []
    
    for step_name, step_func in steps:
        try:
            result = step_func()
            results.append((step_name, result))
            
            if result:
                print(f"✅ {step_name} 完成")
            else:
                print(f"❌ {step_name} 失败")
                break
                
        except KeyboardInterrupt:
            print("\n⚠️ 用户中断测试")
            break
        except Exception as e:
            print(f"❌ {step_name} 异常: {e}")
            results.append((step_name, False))
            break
    
    # 输出测试总结
    print_step(6, "测试总结")
    
    print("测试步骤完成情况:")
    for step_name, result in results:
        status = "✅ 成功" if result else "❌ 失败"
        print(f"  {step_name}: {status}")
    
    # 成功的步骤数
    success_count = sum(1 for _, result in results if result)
    total_count = len(results)
    
    print(f"\n总体进度: {success_count}/{total_count}")
    
    if success_count == total_count:
        print("\n🎉 恭喜！所有测试步骤都已完成！")
        print("\n下一步操作：")
        print("1. 打开 Tableau Desktop")
        print("2. 连接 -> 到服务器 -> PostgreSQL")
        print("3. 输入连接信息（服务器: localhost, 端口: 5432, 数据库: astock）")
        print("4. 选择数据表: ads.ads_stock_factor_wide")
        print("5. 参考 tableau_dashboard_instructions.md 创建看板")
        print("6. 享受可视化分析的乐趣！")
    else:
        print(f"\n⚠️ 还有 {total_count - success_count} 个步骤需要完成")
        print("请根据上面的错误信息解决问题后重试")
    
    print("\n📖 相关文档：")
    print("- tableau_connection_guide.md (PostgreSQL连接指南)")
    print("- tableau_dashboard_instructions.md (看板创建说明)")
    print("- tableau/calculated_fields.md (计算字段说明)")
    print("- TABLEAU_TEST_MANUAL.md (完整测试手册)")

if __name__ == "__main__":
    main()