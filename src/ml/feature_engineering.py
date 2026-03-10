# ============================================================
# 特征工程：技术因子、财务因子、资金因子
# 行业中性化（减去行业均值）
# ============================================================
import pandas as pd
import numpy as np
from sklearn.preprocessing import RobustScaler
from sklearn.impute import SimpleImputer
from typing import Tuple, List
import logging

logger = logging.getLogger(__name__)


class FeatureEngineer:
    """
    特征工程：
    - 技术因子、财务因子、资金因子
    - 行业中性化（减去行业均值）
    - 市值中性化（回归残差）
    """
    
    # 原始特征列
    TECH_FEATURES = [
        'price_deviation_ma20', 'boll_position',
        'vol_ma5', 'pct_chg'
    ]
    
    FINANCE_FEATURES = [
        'pe_ttm', 'pb', 'roe',
        'gross_profit_margin', 'revenue_yoy',
        'net_profit_yoy', 'debt_to_asset_ratio', 'current_ratio'
    ]
    
    FUND_FEATURES = [
        'fund_hold_ratio', 'fund_hold_count'
    ]
    
    ALL_FEATURES = TECH_FEATURES + FINANCE_FEATURES + FUND_FEATURES
    
    def __init__(self):
        """初始化特征工程器"""
        self.imputer = SimpleImputer(strategy='median')
        self.scaler = RobustScaler()  # 对异常值更鲁棒
        self.feature_names_: List[str] = []
    
    def add_momentum_features(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        衍生动量因子
        
        Args:
            df: 原始数据 DataFrame
        
        Returns:
            添加动量因子后的 DataFrame
        """
        df = df.sort_values(['code', 'trade_date'])
        
        for window in [5, 10, 20]:
            df[f'momentum_{window}d'] = df.groupby('code')['close'].transform(
                lambda x: x.pct_change(window)
            )
        
        # 量价背离：成交量变化 vs 价格变化
        df['vol_price_divergence'] = (
            df.groupby('code')['volume'].transform(lambda x: x.pct_change(5))
            - df.groupby('code')['close'].transform(lambda x: x.pct_change(5))
        )
        
        logger.debug("[Feature] 动量因子计算完成")
        return df
    
    def add_rsi_feature(self, df: pd.DataFrame, window: int = 14) -> pd.DataFrame:
        """
        计算 RSI 相对强弱指标
        
        Args:
            df: 原始数据 DataFrame
            window: RSI 计算窗口，默认 14
        
        Returns:
            添加 RSI 后的 DataFrame
        """
        def calc_rsi(series):
            delta = series.diff()
            gain = delta.clip(lower=0).rolling(window).mean()
            loss = (-delta.clip(upper=0)).rolling(window).mean()
            rs = gain / loss.replace(0, np.nan)
            return 100 - (100 / (1 + rs))
        
        df['rsi_14'] = df.groupby('code')['close'].transform(calc_rsi)
        
        logger.debug("[Feature] RSI 计算完成")
        return df
    
    def add_ma_features(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        计算移动平均线相关特征
        
        Args:
            df: 原始数据 DataFrame
        
        Returns:
            添加均线特征后的 DataFrame
        """
        df = df.sort_values(['code', 'trade_date'])
        
        # 移动平均线
        for window in [5, 10, 20, 60]:
            df[f'ma{window}'] = df.groupby('code')['close'].transform(
                lambda x: x.rolling(window, min_periods=1).mean()
            )
        
        # 价格偏离 MA20
        if 'ma20' in df.columns:
            df['price_deviation_ma20'] = (df['close'] - df['ma20']) / df['ma20']
        
        # 布林带
        df['boll_mid'] = df.groupby('code')['close'].transform(
            lambda x: x.rolling(20, min_periods=1).mean()
        )
        df['boll_std'] = df.groupby('code')['close'].transform(
            lambda x: x.rolling(20, min_periods=1).std()
        )
        df['boll_upper'] = df['boll_mid'] + 2 * df['boll_std']
        df['boll_lower'] = df['boll_mid'] - 2 * df['boll_std']
        
        # 布林带位置
        df['boll_position'] = (
            (df['close'] - df['boll_lower']) / 
            (df['boll_upper'] - df['boll_lower']).replace(0, np.nan)
        ).fillna(0.5)
        
        logger.debug("[Feature] 均线特征计算完成")
        return df
    
    def neutralize_industry(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        行业中性化：减去同期行业均值
        
        Args:
            df: 原始数据 DataFrame
        
        Returns:
            行业中性化后的 DataFrame
        """
        if 'sw_industry_level1' not in df.columns:
            logger.warning("[Feature] 缺少行业信息，跳过行业中性化")
            return df
        
        for feat in self.ALL_FEATURES:
            if feat in df.columns:
                industry_mean = df.groupby(
                    ['trade_date', 'sw_industry_level1']
                )[feat].transform('mean')
                df[f'{feat}_neutral'] = df[feat] - industry_mean
        
        logger.debug("[Feature] 行业中性化完成")
        return df
    
    def add_target_label(
        self, 
        df: pd.DataFrame, 
        hold_days: int = 5,
        threshold: float = 0.03
    ) -> pd.DataFrame:
        """
        添加预测目标标签
        
        Args:
            df: 原始数据 DataFrame
            hold_days: 持有天数
            threshold: 上涨阈值
        
        Returns:
            添加标签后的 DataFrame
        """
        df = df.sort_values(['code', 'trade_date'])
        
        # 未来 N 日收益率
        df['future_return'] = df.groupby('code')['close'].transform(
            lambda x: x.shift(-hold_days) / x - 1
        )
        
        # 分类标签
        df['label'] = (df['future_return'] > threshold).astype(int)
        
        logger.debug(f"[Feature] 标签计算完成，正样本比例: {df['label'].mean():.4f}")
        return df
    
    def build_feature_matrix(
        self, 
        df: pd.DataFrame,
        add_labels: bool = True
    ) -> Tuple[np.ndarray, np.ndarray, List[str]]:
        """
        构建最终特征矩阵
        
        Args:
            df: 原始数据 DataFrame
            add_labels: 是否添加标签
        
        Returns:
            X (特征矩阵), y (标签), feature_names (特征名列表)
        """
        logger.info("[Feature] 开始构建特征矩阵...")
        
        # 计算衍生特征
        df = self.add_ma_features(df)
        df = self.add_momentum_features(df)
        df = self.add_rsi_feature(df)
        df = self.neutralize_industry(df)
        
        # 汇总所有特征列
        extra_features = [
            'momentum_5d', 'momentum_10d', 'momentum_20d',
            'vol_price_divergence', 'rsi_14'
        ]
        
        neutral_features = [
            f'{f}_neutral' for f in self.ALL_FEATURES
            if f'{f}_neutral' in df.columns
        ]
        
        feature_cols = self.ALL_FEATURES + extra_features + neutral_features
        feature_cols = [c for c in feature_cols if c in df.columns]
        
        if add_labels:
            df = self.add_target_label(df)
            # 去除未来信息（防止标签泄露）
            df_clean = df.dropna(subset=['label', 'future_return'])
            y = df_clean['label'].values
        else:
            df_clean = df
            y = None
        
        X = df_clean[feature_cols].values
        
        # 填补缺失值 + 标准化
        X = self.imputer.fit_transform(X)
        X = self.scaler.fit_transform(X)
        
        self.feature_names_ = feature_cols
        
        logger.info(f"[Feature] 特征矩阵构建完成: shape={X.shape}")
        if y is not None:
            logger.info(f"  正样本比例: {y.mean():.4f}")
        
        return X, y, feature_cols