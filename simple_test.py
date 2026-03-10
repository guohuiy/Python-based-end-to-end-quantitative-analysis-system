#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
简化版数据源测试脚本
不依赖配置文件，直接测试数据采集功能
"""

import sys
import os
import pandas as pd
from datetime import datetime, timedelta

# 添加项目路径
sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'src'))

def test_akshare_basic():
    """测试AKShare基本功能"""
    print("=" * 60)
    print("测试AKShare基本功能")
    print("=" * 60)
    
    try:
        import akshare as ak
        
        # 1. 测试股票列表
        print("1. 测试股票列表获取...")
        df = ak.stock_info_a_code_name()
        print(f"   股票列表获取成功，共 {len(df)} 只股票")
        if not df.empty:
            print(f"   前5只股票: {df.head()['code'].tolist()}")
        
        # 2. 测试单只股票日线
        print("2. 测试单只股票日线数据...")
        test_code = "000001"
        df = ak.stock_zh_a_hist(
            symbol=test_code,
            period="daily",
            start_date=(datetime.today() - timedelta(days=7)).strftime('%Y%m%d'),
            end_date=datetime.today().strftime('%Y%m%d'),
            adjust="hfq"
        )
        print(f"   {test_code} 日线数据获取成功，共 {len(df)} 条记录")
        if not df.empty:
            print(f"   数据列: {df.columns.tolist()}")
            print(f"   最新收盘价: {df.iloc[-1]['收盘']}")
        
        # 3. 测试财务数据
        print("3. 测试财务数据...")
        try:
            df_fin = ak.stock_a_lg_indicator(symbol=test_code)
            print(f"   财务指标数据: {len(df_fin)} 条")
        except Exception as e:
            print(f"   财务数据获取失败: {e}")
        
        # 4. 测试行业数据
        print("4. 测试行业数据...")
        df_ind = ak.stock_board_industry_name_em()
        print(f"   行业数据获取成功，共 {len(df_ind)} 个行业")
        
        print("AKShare基本功能测试完成 ✓")
        return True
        
    except Exception as e:
        print(f"AKShare测试失败: {e}")
        return False

def test_baostock_basic():
    """测试baostock基本功能"""
    print("\n" + "=" * 60)
    print("测试baostock基本功能")
    print("=" * 60)
    
    try:
        import baostock as bs
        
        # 登录
        print("1. 登录baostock...")
        login_result = bs.login()
        if login_result.error_code != '0':
            print(f"   登录失败: {login_result.error_msg}")
            return False
        print("   登录成功")
        
        # 2. 测试单只股票日线
        print("2. 测试单只股票日线数据...")
        test_code = "000001"
        if test_code.startswith('6'):
            bs_code = f"sh.{test_code}"
        else:
            bs_code = f"sz.{test_code}"
        
        rs = bs.query_history_k_data_plus(
            code=bs_code,
            fields="date,code,open,high,low,close,volume,amount,turn,pctChg",
            start_date=(datetime.today() - timedelta(days=7)).strftime('%Y-%m-%d'),
            end_date=datetime.today().strftime('%Y-%m-%d'),
            frequency="d",
            adjustflag="2"  # 前复权
        )
        
        data_list = []
        while (rs.error_code == '0') & rs.next():
            data_list.append(rs.get_row_data())
        
        if data_list:
            df = pd.DataFrame(data_list, columns=rs.fields)
            print(f"   {test_code} 日线数据获取成功，共 {len(df)} 条记录")
            print(f"   数据列: {df.columns.tolist()}")
            print(f"   最新收盘价: {df.iloc[-1]['close']}")
        else:
            print(f"   {test_code} 无数据")
        
        # 登出
        bs.logout()
        print("baostock基本功能测试完成 ✓")
        return True
        
    except Exception as e:
        print(f"baostock测试失败: {e}")
        try:
            bs.logout()
        except:
            pass
        return False

def test_data_comparison():
    """对比两种数据源的数据"""
    print("\n" + "=" * 60)
    print("数据源对比测试")
    print("=" * 60)
    
    try:
        import akshare as ak
        import baostock as bs
        
        test_code = "000001"
        start_date = (datetime.today() - timedelta(days=7)).strftime('%Y%m%d')
        end_date = datetime.today().strftime('%Y%m%d')
        
        # AKShare数据
        print("1. 获取AKShare数据...")
        df_ak = ak.stock_zh_a_hist(
            symbol=test_code,
            period="daily",
            start_date=start_date,
            end_date=end_date,
            adjust="hfq"
        )
        print(f"   AKShare: {len(df_ak)} 条记录")
        
        # baostock数据
        print("2. 获取baostock数据...")
        login_result = bs.login()
        if login_result.error_code == '0':
            if test_code.startswith('6'):
                bs_code = f"sh.{test_code}"
            else:
                bs_code = f"sz.{test_code}"
            
            rs = bs.query_history_k_data_plus(
                code=bs_code,
                fields="date,code,open,high,low,close,volume,amount,turn,pctChg",
                start_date=(datetime.today() - timedelta(days=7)).strftime('%Y-%m-%d'),
                end_date=datetime.today().strftime('%Y-%m-%d'),
                frequency="d",
                adjustflag="2"
            )
            
            data_list = []
            while (rs.error_code == '0') & rs.next():
                data_list.append(rs.get_row_data())
            
            if data_list:
                df_bs = pd.DataFrame(data_list, columns=rs.fields)
                print(f"   baostock: {len(df_bs)} 条记录")
                
                # 对比收盘价
                if not df_ak.empty and not df_bs.empty:
                    print("3. 数据对比...")
                    # 转换日期格式进行对比
                    df_ak['date'] = pd.to_datetime(df_ak['日期']).dt.strftime('%Y-%m-%d')
                    df_bs['date'] = pd.to_datetime(df_bs['date']).dt.strftime('%Y-%m-%d')
                    
                    # 取最新一天的数据对比
                    latest_date = df_ak['date'].max()
                    ak_price = df_ak[df_ak['date'] == latest_date]['收盘'].iloc[0]
                    bs_price = float(df_bs[df_bs['date'] == latest_date]['close'].iloc[0])
                    
                    print(f"   最新交易日: {latest_date}")
                    print(f"   AKShare收盘价: {ak_price}")
                    print(f"   baostock收盘价: {bs_price}")
                    print(f"   价格差异: {abs(ak_price - bs_price):.4f}")
            
            bs.logout()
        
        print("数据源对比测试完成 ✓")
        return True
        
    except Exception as e:
        print(f"数据对比测试失败: {e}")
        return False

def main():
    """主测试函数"""
    print("A股数据采集器简化测试")
    print(f"测试时间: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"Python版本: {sys.version}")
    
    # 记录测试结果
    results = {}
    
    # 测试AKShare
    results['akshare'] = test_akshare_basic()
    
    # 测试baostock
    results['baostock'] = test_baostock_basic()
    
    # 数据对比测试
    results['comparison'] = test_data_comparison()
    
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
        print("🎉 所有测试通过！数据源功能正常。")
        return 0
    else:
        print("⚠️  部分测试失败，请检查网络连接和数据源可用性。")
        return 1

if __name__ == "__main__":
    sys.exit(main())