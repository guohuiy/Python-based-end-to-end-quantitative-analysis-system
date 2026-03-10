# ============================================================
# 数据采集流水线与 ODS 存储
# ============================================================
import pandas as pd
from pathlib import Path
from typing import List, Optional
from concurrent.futures import ThreadPoolExecutor, as_completed
import logging

from .fetch_akshare import AStockDataFetcher

logger = logging.getLogger(__name__)


def save_to_parquet(
    df: pd.DataFrame, 
    layer: str, 
    table: str, 
    partition_date: str,
    base_path: str = "data/ods"
) -> None:
    """
    保存数据到本地 Parquet（模拟 HDFS ODS 层）
    生产环境替换为 hdfs.put() 或 spark.write.parquet()
    
    Args:
        df: 要保存的 DataFrame
        layer: 数据层（如 'ods'）
        table: 表名
        partition_date: 分区日期
        base_path: 基础存储路径
    """
    if df.empty:
        logger.warning(f"[ODS] {table} 数据为空，跳过保存")
        return
    
    output_path = Path(base_path) / layer / table / f"dt={partition_date}"
    output_path.mkdir(parents=True, exist_ok=True)
    
    file_path = output_path / "part-00000.parquet"
    df.to_parquet(file_path, index=False)
    logger.info(f"[ODS] 保存 {len(df)} 行 -> {file_path}")


def run_daily_ingestion(
    trade_date: str, 
    max_workers: int = 5,
    stock_limit: Optional[int] = None,
    data_source: str = 'akshare'
) -> dict:
    """
    每日全量/增量数据采集入口
    
    Args:
        trade_date: 交易日期，格式 YYYY-MM-DD
        max_workers: 并行采集的最大工作线程数
        stock_limit: 限制采集股票数量（用于测试），None 表示不限制
        data_source: 数据源，'akshare' 或 'baostock'
    
    Returns:
        采集统计信息字典
    """
    logger.info(f"====== 开始数据采集 trade_date={trade_date} ======")
    logger.info(f"使用数据源: {data_source}")
    
    fetcher = AStockDataFetcher(
        start_date=trade_date,
        end_date=trade_date,
        data_source=data_source
    )
    
    stats = {
        'trade_date': trade_date,
        'stock_list_count': 0,
        'price_count': 0,
        'failed_codes': []
    }
    
    # 1. 股票列表
    logger.info("[Step 1] 获取股票列表...")
    stock_list = fetcher.fetch_stock_list()
    if stock_list.empty:
        logger.error("股票列表获取失败，终止采集")
        return stats
    
    stats['stock_list_count'] = len(stock_list)
    save_to_parquet(stock_list, "ods", "stock_info", trade_date)
    
    # 2. 批量拉取行情（生产环境配合 ThreadPoolExecutor 并行）
    logger.info("[Step 2] 批量获取行情数据...")
    codes = stock_list['stock_code'].tolist()
    if stock_limit:
        codes = codes[:stock_limit]
        logger.info(f"  限制采集前 {stock_limit} 只股票")
    
    all_prices = []
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = {
            executor.submit(fetcher.fetch_daily_price, code): code
            for code in codes
        }
        
        for future in as_completed(futures):
            code = futures[future]
            try:
                df = future.result()
                if not df.empty:
                    all_prices.append(df)
            except Exception as e:
                logger.warning(f"  {code} 采集失败: {e}")
                stats['failed_codes'].append(code)
    
    if all_prices:
        df_all = pd.concat(all_prices, ignore_index=True)
        stats['price_count'] = len(df_all)
        save_to_parquet(df_all, "ods", "daily_price", trade_date)
    else:
        logger.warning("未获取到任何行情数据")
    
    # 3. 获取行业分类
    logger.info("[Step 3] 获取行业分类...")
    industry_data = fetcher.fetch_industry_data()
    if not industry_data.empty:
        save_to_parquet(industry_data, "ods", "industry_info", trade_date)
    
    # 4. 获取指数行情（沪深300）
    logger.info("[Step 4] 获取指数行情...")
    index_data = fetcher.fetch_index_daily('000300')
    if not index_data.empty:
        save_to_parquet(index_data, "ods", "index_daily", trade_date)
    
    logger.info("====== 采集完成 ======")
    logger.info(f"  股票列表: {stats['stock_list_count']}")
    logger.info(f"  行情记录: {stats['price_count']}")
    logger.info(f"  失败数量: {len(stats['failed_codes'])}")
    
    return stats


def run_financial_ingestion(
    trade_date: str,
    stock_codes: Optional[List[str]] = None,
    max_workers: int = 3
) -> dict:
    """
    财务数据采集（每季度运行）
    
    Args:
        trade_date: 交易日期
        stock_codes: 要采集的股票代码列表，None 表示全部
        max_workers: 并行工作线程数
    
    Returns:
        采集统计信息
    """
    logger.info(f"====== 开始财务数据采集 trade_date={trade_date} ======")
    
    fetcher = AStockDataFetcher(trade_date, trade_date)
    
    stats = {
        'trade_date': trade_date,
        'success_count': 0,
        'failed_count': 0
    }
    
    # 如果未指定股票代码，获取全量列表
    if stock_codes is None:
        stock_list = fetcher.fetch_stock_list()
        if stock_list.empty:
            return stats
        stock_codes = stock_list['stock_code'].tolist()
    
    all_financial = []
    
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = {
            executor.submit(fetcher.fetch_financial_data, code): code
            for code in stock_codes
        }
        
        for future in as_completed(futures):
            code = futures[future]
            try:
                df_ind, df_fin = future.result()
                if not df_ind.empty:
                    df_ind['stock_code'] = code
                    all_financial.append(df_ind)
                    stats['success_count'] += 1
            except Exception as e:
                logger.debug(f"  {code} 财务数据获取失败: {e}")
                stats['failed_count'] += 1
    
    if all_financial:
        df_all = pd.concat(all_financial, ignore_index=True)
        save_to_parquet(df_all, "ods", "financial", trade_date)
    
    logger.info("====== 财务数据采集完成 ======")
    logger.info(f"  成功: {stats['success_count']}")
    logger.info(f"  失败: {stats['failed_count']}")
    
    return stats


def run_fund_holding_ingestion(quarter: str) -> dict:
    """
    基金持仓数据采集
    
    Args:
        quarter: 季度，如 '2023年三季度'
    
    Returns:
        采集统计信息
    """
    logger.info(f"====== 开始基金持仓采集 quarter={quarter} ======")
    
    fetcher = AStockDataFetcher('', '')
    df = fetcher.fetch_fund_holding(quarter)
    
    stats = {
        'quarter': quarter,
        'count': len(df) if not df.empty else 0
    }
    
    if not df.empty:
        # 用季度作为分区
        partition = quarter.replace('年', 'Q').replace('季度', '').replace('一', '1').replace('二', '2').replace('三', '3').replace('四', '4')
        save_to_parquet(df, "ods", "fund_holding", partition)
    
    logger.info(f"  采集记录数: {stats['count']}")
    return stats