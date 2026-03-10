# ============================================================
# 特征工程单元测试
# ============================================================
import pytest
import pandas as pd
import numpy as np
import sys
sys.path.insert(0, 'src')

from ml.feature_engineering import FeatureEngineer


@pytest.fixture
def sample_df():
    """构造测试用样本数据"""
    np.random.seed(42)
    n = 200
    dates = pd.date_range('2023-01-01', periods=n, freq='B')
    codes = ['000001', '000002']
    records = []
    for code in codes:
        close_prices = 10 + np.cumsum(np.random.randn(n) * 0.2)
        for i, date in enumerate(dates):
            records.append({
                'code': code,
                'trade_date': date.strftime('%Y-%m-%d'),
                'close': round(close_prices[i], 2),
                'volume': np.random.randint(1e6, 1e8),
                'pct_chg': np.random.randn() * 2,
                'pe_ttm': np.random.uniform(10, 50),
                'pb': np.random.uniform(1, 5),
                'roe': np.random.uniform(5, 25),
                'gross_profit_margin': np.random.uniform(0.1, 0.5),
                'revenue_yoy': np.random.uniform(-0.1, 0.3),
                'net_profit_yoy': np.random.uniform(-0.1, 0.3),
                'debt_to_asset_ratio': np.random.uniform(0.2, 0.7),
                'current_ratio': np.random.uniform(1, 3),
                'fund_hold_ratio': np.random.uniform(0, 0.1),
                'fund_hold_count': np.random.randint(0, 50),
                'sw_industry_level1': np.random.choice(['金融', '医药', '科技']),
            })
    return pd.DataFrame(records)


class TestFeatureEngineer:
    
    def test_momentum_features(self, sample_df):
        """测试动量因子计算"""
        fe = FeatureEngineer()
        df = fe.add_momentum_features(sample_df)
        
        assert 'momentum_5d' in df.columns
        assert 'momentum_10d' in df.columns
        assert 'momentum_20d' in df.columns
        assert 'vol_price_divergence' in df.columns
    
    def test_rsi_range(self, sample_df):
        """测试 RSI 值范围在 [0, 100]"""
        fe = FeatureEngineer()
        df = fe.add_rsi_feature(sample_df)
        
        assert 'rsi_14' in df.columns
        valid_rsi = df['rsi_14'].dropna()
        assert (valid_rsi >= 0).all() and (valid_rsi <= 100).all()
    
    def test_feature_matrix_shape(self, sample_df):
        """测试特征矩阵形状"""
        fe = FeatureEngineer()
        sample_df['label'] = np.random.randint(0, 2, len(sample_df))
        sample_df['future_return'] = np.random.randn(len(sample_df)) * 0.03
        
        X, y, feature_names = fe.build_feature_matrix(sample_df)
        
        assert X.shape[0] == y.shape[0]
        assert X.shape[1] == len(feature_names)
        assert not pd.isnull(X).any()
    
    def test_no_future_leak(self, sample_df):
        """验证特征中不含未来信息"""
        fe = FeatureEngineer()
        sample_df['label'] = np.random.randint(0, 2, len(sample_df))
        sample_df['future_return'] = np.random.randn(len(sample_df)) * 0.03
        
        X, y, feature_names = fe.build_feature_matrix(sample_df)
        
        forbidden = ['future_return', 'label']
        for f in forbidden:
            assert f not in feature_names