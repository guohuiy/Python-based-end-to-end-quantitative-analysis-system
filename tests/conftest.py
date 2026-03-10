# ============================================================
# pytest 全局 Fixture 配置
# ============================================================
import pytest
import pandas as pd
import numpy as np
from unittest.mock import MagicMock
from sqlalchemy import create_engine
import os

# ── 数据库连接 Fixture ─────────────────────────────────────
@pytest.fixture(scope='session')
def test_engine():
    """
    测试用 PostgreSQL 连接
    优先读取环境变量，本地开发回退到 SQLite 内存库
    """
    pg_url = os.environ.get('TEST_DATABASE_URL')
    if pg_url:
        engine = create_engine(pg_url)
    else:
        # 本地开发无 PostgreSQL 时使用 SQLite 内存库
        engine = create_engine(
            'sqlite:///:memory:',
            connect_args={'check_same_thread': False}
        )
    yield engine
    engine.dispose()


@pytest.fixture(scope='session')
def mock_engine():
    """Mock 数据库连接（不依赖真实数据库的单元测试）"""
    return MagicMock()


# ── 基础样本数据 Fixture ───────────────────────────────────
@pytest.fixture(scope='module')
def base_stock_df():
    """
    通用股票样本数据
    覆盖 3 支股票 × 300 个交易日
    包含完整的特征字段和标签
    """
    np.random.seed(2024)
    codes = ['000001', '000002', '600519']
    dates = pd.bdate_range('2022-01-01', periods=300).strftime('%Y-%m-%d')
    industries = {'000001': '金融', '000002': '房地产', '600519': '食品饮料'}
    records = []
    for code in codes:
        price = 20.0 + np.random.randn() * 5
        for date in dates:
            price = max(price * (1 + np.random.randn() * 0.02), 1.0)
            records.append({
                'code': code,
                'trade_date': date,
                'close': round(price, 2),
                'open': round(price * (1 + np.random.randn() * 0.005), 2),
                'high': round(price * (1 + abs(np.random.randn()) * 0.01), 2),
                'low': round(price * (1 - abs(np.random.randn()) * 0.01), 2),
                'volume': np.random.randint(int(1e6), int(1e8)),
                'amount': np.random.uniform(1e7, 1e9),
                'pct_chg': np.random.randn() * 2,
                'pe_ttm': np.random.uniform(10, 60),
                'pb': np.random.uniform(1, 8),
                'roe': np.random.uniform(5, 30),
                'gross_profit_margin': np.random.uniform(0.1, 0.6),
                'revenue_yoy': np.random.uniform(-0.15, 0.4),
                'net_profit_yoy': np.random.uniform(-0.2, 0.5),
                'debt_to_asset_ratio': np.random.uniform(0.2, 0.75),
                'current_ratio': np.random.uniform(0.8, 3.5),
                'fund_hold_ratio': np.random.uniform(0, 0.15),
                'fund_hold_count': np.random.randint(0, 80),
                'price_deviation_ma20': np.random.randn() * 0.06,
                'boll_position': np.random.uniform(0, 1),
                'vol_ma5': np.random.randint(int(1e6), int(1e8)),
                'sw_industry_level1': industries[code],
                'sw_industry_level2': industries[code] + '-细分',
                'market_cap_level': np.random.choice(['大盘股', '中盘股', '小盘股']),
                'market_cap': np.random.uniform(1e9, 5e11),
                'label_5d_up': np.random.randint(0, 2),
                'future_5d_return': np.random.randn() * 0.03,
            })
    df = pd.DataFrame(records)
    df['trade_date'] = pd.to_datetime(df['trade_date'])
    return df


@pytest.fixture(scope='module')
def base_pred_df():
    """
    通用预测结果样本数据
    100 支股票 × 50 个回测周期
    """
    np.random.seed(2024)
    dates = pd.bdate_range('2022-01-01', periods=50, freq='5B').strftime('%Y-%m-%d')
    codes = [f'{i:06d}' for i in range(1, 101)]
    records = []
    for date in dates:
        for code in codes:
            records.append({
                'trade_date': date,
                'code': code,
                'pred_prob': np.random.uniform(0.2, 0.9),
                'future_5d_return': np.random.randn() * 0.03,
            })
    return pd.DataFrame(records)


# ── 辅助工具 Fixture ────────────────────────────────────────
@pytest.fixture
def assert_df_valid():
    """DataFrame 有效性断言工具"""
    def _assert(df: pd.DataFrame,
                min_rows: int = 1,
                required_cols: list = None,
                no_null_cols: list = None):
        assert isinstance(df, pd.DataFrame), "返回值应为 DataFrame"
        assert len(df) >= min_rows, f"行数应 >= {min_rows}，实际 {len(df)}"
        if required_cols:
            for col in required_cols:
                assert col in df.columns, f"缺少必要列: {col}"
        if no_null_cols:
            for col in no_null_cols:
                assert df[col].notna().all(), f"列 '{col}' 不应含空值"
    return _assert


@pytest.fixture
def assert_metrics_valid():
    """绩效指标有效性断言工具"""
    def _assert(metrics: dict):
        required = [
            'total_return', 'annual_return', 'volatility',
            'sharpe_ratio', 'max_drawdown', 'win_rate'
        ]
        for key in required:
            assert key in metrics, f"绩效指标缺少: {key}"
        assert 0 <= metrics['win_rate'] <= 1, \
            f"胜率应在 [0,1]，实际 {metrics['win_rate']}"
        assert metrics['max_drawdown'] <= 0, \
            f"最大回撤应 <= 0，实际 {metrics['max_drawdown']}"
        assert metrics['volatility'] >= 0, \
            f"波动率应 >= 0，实际 {metrics['volatility']}"
    return _assert