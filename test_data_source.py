#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
数据源测试脚本
测试AKShare和baostock双数据源的数据采集功能
"""

import sys
import os
import pandas as pd
from datetime import datetime, timedelta

# 添加项目路径
sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'src'))

from ingestion.fetch_akshare import AStockDataFetcher
from ingestion.pipeline import run_daily_ingestion

def test_akshare_data_source():
    """测试AKShare数据源"""
    print("=" * 60)
    print("测试AKShare数据源")
    print("=" * 60)
    
    # 设置测试日期
    end_date = datetime.today().strftime('%Y-%m-%d')
    start_date = (datetime.today() - timedelta(days=7)).strftime('%Y-%m-%d')
    
    # 创建数据采集器
    fetcher = AStockDataFetcher(
        start_date=start_date,
        end_date=end_date,
        data_source='akshare'
    )
    
    try:
        # 1. 测试股票列表获取
        print("1. 测试股票列表获取...")
        stock_list = fetcher.fetch_stock_list()
        print(f"   股票列表获取成功，共 {len(stock_list)} 只股票")
        if not stock_list.empty:
            print(f"   前5只股票: {stock_list.head()['stock_code'].tolist()}")
        
        # 2. 测试单只股票日线数据
        print("2. 测试单只股票日线数据...")
        test_code = "000001"  # 平安银行
        daily_data = fetcher.fetch_daily_price(test_code, adjust='hfq')
        print(f"   {test_code} 日线数据获取成功，共 {len(daily_data)} 条记录")
        if not daily_data.empty:
            print(f"   数据列: {daily_data.columns.tolist()}")
            print(f"   最新价格: {daily_data.iloc[-1]['close']}")
        
        # 3. 测试批量获取
        print("3. 测试批量获取...")
        test_codes = ["000001", "000002", "600000", "600036"]
        batch_data = fetcher.fetch_batch_daily_prices(test_codes, adjust='hfq', max_workers=3)
        print(f"   批量获取成功，共 {len(batch_data)} 条记录")
        
        # 4. 测试财务数据
        print("4. 测试财务数据...")
        fin_ind, fin_abs = fetcher.fetch_financial_data(test_code)
        print(f"   财务指标数据: {len(fin_ind)} 条")
        print(f"   财务摘要数据: {len(fin_abs)} 条")
        
        # 5. 测试行业数据
        print("5. 测试行业数据...")
        industry_data = fetcher.fetch_industry_data()
        print(f"   行业数据获取成功，共 {len(industry_data)} 个行业")
        
        # 6. 测试指数数据
        print("6. 测试指数数据...")
        index_data = fetcher.fetch_index_daily('000300')
        print(f"   沪深300指数数据: {len(index_data)} 条")
        
        fetcher.close()
        print("AKShare数据源测试完成 ✓")
        
    except Exception as e:
        print(f"AKShare数据源测试失败: {e}")
        fetcher.close()
        return False
    
    return True

def test_baostock_data_source():
    """测试baostock数据源"""
    print("\n" + "=" * 60)
    print("测试baostock数据源")
    print("=" * 60)
    
    # 设置测试日期
    end_date = datetime.today().strftime('%Y-%m-%d')
    start_date = (datetime.today() - timedelta(days=7)).strftime('%Y-%m-%d')
    
    # 创建数据采集器
    fetcher = AStockDataFetcher(
        start_date=start_date,
        end_date=end_date,
        data_source='baostock'
    )
    
    try:
        # 1. 测试单只股票日线数据
        print("1. 测试单只股票日线数据...")
        test_code = "000001"  # 平安银行
        daily_data = fetcher.fetch_daily_price(test_code, adjust='hfq')
        print(f"   {test_code} 日线数据获取成功，共 {len(daily_data)} 条记录")
        if not daily_data.empty:
            print(f"   数据列: {daily_data.columns.tolist()}")
            print(f"   最新价格: {daily_data.iloc[-1]['close']}")
        
        # 2. 测试批量获取
        print("2. 测试批量获取...")
        test_codes = ["000001", "000002", "600000", "600036"]
        batch_data = fetcher.fetch_batch_daily_prices(test_codes, adjust='hfq', max_workers=3)
        print(f"   批量获取成功，共 {len(batch_data)} 条记录")
        
        fetcher.close()
        print("baostock数据源测试完成 ✓")
        
    except Exception as e:
        print(f"baostock数据源测试失败: {e}")
        fetcher.close()
        return False
    
    return True

def test_pipeline_integration():
    """测试pipeline集成"""
    print("\n" + "=" * 60)
    print("测试Pipeline集成")
    print("=" * 60)
    
    try:
        # 测试AKShare pipeline
        print("1. 测试AKShare Pipeline...")
        stats_akshare = run_daily_ingestion(
            trade_date=datetime.today().strftime('%Y-%m-%d'),
            max_workers=3,
            stock_limit=5,  # 限制5只股票用于测试
            data_source='akshare'
        )
        print(f"   AKShare Pipeline完成: {stats_akshare}")
        
        # 测试baostock pipeline
        print("2. 测试baostock Pipeline...")
        stats_baostock = run_daily_ingestion(
            trade_date=datetime.today().strftime('%Y-%m-%d'),
            max_workers=3,
            stock_limit=5,  # 限制5只股票用于测试
            data_source='baostock'
        )
        print(f"   baostock Pipeline完成: {stats_baostock}")
        
        print("Pipeline集成测试完成 ✓")
        return True
        
    except Exception as e:
        print(f"Pipeline集成测试失败: {e}")
        return False

def main():
    """主测试函数"""
    print("A股数据采集器测试")
    print(f"测试时间: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"Python版本: {sys.version}")
    
    # 记录测试结果
    results = {}
    
    # 测试AKShare数据源
    results['akshare'] = test_akshare_data_source()
    
    # 测试baostock数据源
    results['baostock'] = test_baostock_data_source()
    
    # 测试Pipeline集成
    results['pipeline'] = test_pipeline_integration()
    
    # 输出测试总结
    print("\n" + "=" * 60)
    print("测试总结")
    print("=" * 60)
    
    for test_name, result in results.items():
        status = "✓ 通过" if result else "✗ 失败"
        print(f"{test_name.upper()}: {status}")
    
    total_passed = sum(results.values())
    total_tests = len(results)
    
    print(f"\n总计: {total_passed}/{total_tests} 项测试通过")
    
    if total_passed == total_tests:
        print("🎉 所有测试通过！数据源层功能正常。")
        return 0
    else:
        print("⚠️  部分测试失败，请检查数据源连接和网络。")
        return 1

if __name__ == "__main__":
    sys.exit(main())