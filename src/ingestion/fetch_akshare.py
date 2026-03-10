# ============================================================
# A股数据采集器：整合 AKShare 与 baostock 双数据源
# ============================================================
import akshare as ak
import baostock as bs
import pandas as pd
from datetime import datetime
from typing import Tuple, Optional, List
import logging
import os
from config.settings import settings

logger = logging.getLogger(__name__)


class AStockDataFetcher:
    """A 股数据采集器：整合 AKShare 与 baostock 双数据源"""
    
    def __init__(self, start_date: str, end_date: str, data_source: str = 'akshare'):
        """
        初始化数据采集器
        
        Args:
            start_date: 开始日期，格式 YYYY-MM-DD
            end_date: 结束日期，格式 YYYY-MM-DD
            data_source: 数据源选择，'akshare' 或 'baostock'
        """
        self.start_date = start_date.replace('-', '')
        self.end_date = end_date.replace('-', '')
        self.data_source = data_source.lower()
        
        # 数据源配置
        self._init_data_source()
    
    def _init_data_source(self):
        """初始化数据源连接"""
        if self.data_source == 'baostock':
            try:
                # 尝试登录baostock
                login_result = bs.login()
                if login_result.error_code != '0':
                    logger.warning(f"[baostock] 登录失败: {login_result.error_msg}")
                    self.data_source = 'akshare'  # 回退到akshare
                else:
                    logger.info("[baostock] 登录成功")
            except Exception as e:
                logger.warning(f"[baostock] 初始化失败，回退到akshare: {e}")
                self.data_source = 'akshare'
    
    def close(self):
        """关闭数据源连接"""
        if self.data_source == 'baostock':
            try:
                bs.logout()
                logger.info("[baostock] 连接已关闭")
            except Exception as e:
                logger.warning(f"[baostock] 关闭连接失败: {e}")
    
    def fetch_stock_list(self) -> pd.DataFrame:
        """获取全量 A 股股票列表"""
        try:
            df = ak.stock_info_a_code_name()
            df.columns = ['stock_code', 'stock_name']
            df['fetch_date'] = datetime.today().strftime('%Y-%m-%d')
            logger.info(f"[AKShare] 获取股票列表成功，共 {len(df)} 只股票")
            return df
        except Exception as e:
            logger.error(f"[AKShare] 获取股票列表失败: {e}")
            return pd.DataFrame()
    
    def fetch_daily_price(self, stock_code: str, adjust: str = 'hfq') -> pd.DataFrame:
        """
        获取股票日线行情数据，支持AKShare和baostock双数据源
        
        Args:
            stock_code: 股票代码，如 '000001'
            adjust: 复权方式，'hfq'(后复权), 'qfq'(前复权), 'no'(不复权)
        
        Returns:
            包含行情数据的 DataFrame
        """
        if self.data_source == 'baostock':
            return self._fetch_daily_price_baostock(stock_code, adjust)
        else:
            return self._fetch_daily_price_akshare(stock_code, adjust)
    
    def _fetch_daily_price_baostock(self, stock_code: str, adjust: str = 'hfq') -> pd.DataFrame:
        """
        使用 baostock 获取复权历史行情
        支持前复权(2)、后复权(1)、不复权(3)
        
        Args:
            stock_code: 股票代码，如 '000001'
            adjust: 复权方式
        """
        try:
            # 根据代码判断市场
            if stock_code.startswith('6'):
                bs_code = f"sh.{stock_code}"
            else:
                bs_code = f"sz.{stock_code}"
            
            # 设置复权标志
            adjust_flag = "1" if adjust == 'hfq' else "2" if adjust == 'qfq' else "3"
            
            rs = bs.query_history_k_data_plus(
                code=bs_code,
                fields="date,code,open,high,low,close,volume,amount,turn,pctChg",
                start_date=self.start_date,
                end_date=self.end_date,
                frequency="d",
                adjustflag=adjust_flag
            )
            
            data_list = []
            while (rs.error_code == '0') & rs.next():
                data_list.append(rs.get_row_data())
            
            if not data_list:
                logger.warning(f"[baostock] {stock_code} 无数据")
                return pd.DataFrame()
            
            df = pd.DataFrame(data_list, columns=rs.fields)
            # 转换数据类型
            numeric_cols = ['open', 'high', 'low', 'close', 'volume', 'amount', 'turn', 'pctChg']
            for col in numeric_cols:
                df[col] = pd.to_numeric(df[col], errors='coerce')
            
            logger.debug(f"[baostock] {stock_code} 获取 {len(df)} 条记录")
            return df
            
        except Exception as e:
            logger.error(f"[baostock] {stock_code} 获取失败: {e}")
            return pd.DataFrame()
    
    def _fetch_daily_price_akshare(self, stock_code: str, adjust: str = 'hfq') -> pd.DataFrame:
        """
        使用 AKShare 获取历史行情
        
        Args:
            stock_code: 股票代码
            adjust: 复权方式
        """
        try:
            # AKShare的复权参数
            adjust_map = {
                'hfq': 'hfq',  # 后复权
                'qfq': 'qfq',  # 前复权
                'no': None     # 不复权
            }
            
            df = ak.stock_zh_a_hist(
                symbol=stock_code,
                period="daily",
                start_date=self.start_date,
                end_date=self.end_date,
                adjust=adjust_map.get(adjust)
            )
            
            if df.empty:
                logger.warning(f"[AKShare] {stock_code} 无数据")
                return pd.DataFrame()
            
            # 重命名列以保持一致性
            column_mapping = {
                '日期': 'date',
                '股票代码': 'code',
                '开盘': 'open',
                '最高': 'high',
                '最低': 'low',
                '收盘': 'close',
                '成交量': 'volume',
                '成交额': 'amount',
                '振幅': 'amplitude',
                '涨跌幅': 'pctChg',
                '涨跌额': 'change',
                '换手率': 'turn'
            }
            
            df = df.rename(columns=column_mapping)
            
            # 转换日期格式
            df['date'] = pd.to_datetime(df['date']).dt.strftime('%Y-%m-%d')
            df['code'] = stock_code
            
            logger.debug(f"[AKShare] {stock_code} 获取 {len(df)} 条记录")
            return df
            
        except Exception as e:
            logger.error(f"[AKShare] {stock_code} 获取失败: {e}")
            return pd.DataFrame()
    
    def fetch_financial_data(self, stock_code: str) -> Tuple[pd.DataFrame, pd.DataFrame]:
        """
        获取财务数据：PE/PB/ROE/营收/净利润
        
        Args:
            stock_code: 股票代码
        
        Returns:
            (指标数据, 财务摘要数据)
        """
        try:
            # 估值指标
            df_indicator = ak.stock_a_indicator_lg(symbol=stock_code)
            
            # 财务摘要
            try:
                df_finance = ak.stock_financial_abstract_ths(
                    symbol=stock_code, indicator="按年度"
                )
            except Exception:
                df_finance = pd.DataFrame()
            
            logger.debug(f"[AKShare] {stock_code} 财务数据获取成功")
            return df_indicator, df_finance
            
        except Exception as e:
            logger.warning(f"[AKShare] {stock_code} 财务数据获取失败: {e}")
            return pd.DataFrame(), pd.DataFrame()
    
    def fetch_fund_holding(self, quarter: str) -> pd.DataFrame:
        """
        获取基金持仓数据（机构持股）
        
        Args:
            quarter: 季度，如 '2023年三季度'
        
        Returns:
            基金持仓数据
        """
        try:
            df = ak.fund_portfolio_hold_em(symbol=quarter)
            logger.info(f"[AKShare] 基金持仓数据获取成功，共 {len(df)} 条")
            return df
        except Exception as e:
            logger.error(f"[AKShare] 基金持仓数据获取失败: {e}")
            return pd.DataFrame()
    
    def fetch_industry_data(self) -> pd.DataFrame:
        """获取申万行业分类"""
        try:
            # 获取申万行业列表
            df = ak.stock_board_industry_name_em()
            logger.info(f"[AKShare] 行业分类获取成功，共 {len(df)} 个行业")
            return df
        except Exception as e:
            logger.error(f"[AKShare] 行业分类获取失败: {e}")
            return pd.DataFrame()
    
    def fetch_index_daily(self, index_code: str = '000300') -> pd.DataFrame:
        """
        获取指数日线行情
        
        Args:
            index_code: 指数代码，默认沪深300
        
        Returns:
            指数行情数据
        """
        try:
            df = ak.stock_zh_index_daily(symbol=f"sh{index_code}")
            # 转换日期格式为字符串进行比较
            df['date'] = pd.to_datetime(df['date']).dt.strftime('%Y%m%d')
            df = df[
                (df['date'] >= self.start_date) & 
                (df['date'] <= self.end_date)
            ]
            logger.debug(f"[AKShare] 指数 {index_code} 获取 {len(df)} 条记录")
            return df
        except Exception as e:
            logger.error(f"[AKShare] 指数数据获取失败: {e}")
            return pd.DataFrame()
    
    def fetch_batch_daily_prices(self, stock_codes: List[str], adjust: str = 'hfq', max_workers: int = 5) -> pd.DataFrame:
        """
        批量获取股票日线数据
        
        Args:
            stock_codes: 股票代码列表
            adjust: 复权方式
            max_workers: 最大并发数
        
        Returns:
            合并后的DataFrame
        """
        from concurrent.futures import ThreadPoolExecutor, as_completed
        
        all_data = []
        failed_codes = []
        
        def fetch_single(code):
            return code, self.fetch_daily_price(code, adjust)
        
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = {executor.submit(fetch_single, code): code for code in stock_codes}
            
            for future in as_completed(futures):
                code, df = future.result()
                if not df.empty:
                    all_data.append(df)
                else:
                    failed_codes.append(code)
        
        if failed_codes:
            logger.warning(f"批量获取失败的股票: {failed_codes}")
        
        if all_data:
            result = pd.concat(all_data, ignore_index=True)
            logger.info(f"批量获取完成，成功 {len(all_data)} 只股票，共 {len(result)} 条记录")
            return result
        else:
            logger.warning("批量获取无有效数据")
            return pd.DataFrame()
    
    def fetch_stock_basic_info(self, stock_code: str) -> pd.DataFrame:
        """
        获取股票基本信息
        """
        try:
            df = ak.stock_individual_info_em(symbol=stock_code)
            if not df.empty:
                df['stock_code'] = stock_code
                df['fetch_date'] = datetime.today().strftime('%Y-%m-%d')
            return df
        except Exception as e:
            logger.error(f"[AKShare] {stock_code} 基本信息获取失败: {e}")
            return pd.DataFrame()
    
    def fetch_stock_history_minutely(self, stock_code: str, period: str = "5") -> pd.DataFrame:
        """
        获取股票分钟级历史数据
        
        Args:
            stock_code: 股票代码
            period: 周期，'1', '5', '15', '30', '60'
        """
        try:
            df = ak.stock_zh_a_hist_min_em(
                symbol=stock_code,
                period=period,
                adjust=""
            )
            if not df.empty:
                df['code'] = stock_code
                # 转换时间格式
                df['datetime'] = pd.to_datetime(df['时间']).dt.strftime('%Y-%m-%d %H:%M:%S')
            return df
        except Exception as e:
            logger.error(f"[AKShare] {stock_code} 分钟数据获取失败: {e}")
            return pd.DataFrame()
