# ============================================================
# 回测框架单元测试
# ============================================================
import pytest
import pandas as pd
import numpy as np
from src.ml.backtest import SimpleBacktester


@pytest.fixture
def sample_pred_df():
    """构造回测测试数据"""
    np.random.seed(42)
    dates = pd.date_range('2023-01-01', periods=60, freq='5B')
    codes = [f'{i:06d}' for i in range(1, 101)]
    records = []
    for date in dates:
        for code in codes:
            records.append({
                'trade_date': date.strftime('%Y-%m-%d'),
                'code': code,
                'pred_prob': np.random.uniform(0, 1),
                'future_5d_return': np.random.randn() * 0.03,
            })
    return pd.DataFrame(records)


class TestSimpleBacktester:
    def test_output_columns(self, sample_pred_df):
        """测试输出列完整性"""
        bt = SimpleBacktester(top_n=20, hold_days=5)
        result = bt.run(sample_pred_df)
        required_cols = [
            'trade_date', 'avg_return', 'net_return',
            'stock_count', 'cumulative_return'
        ]
        for col in required_cols:
            assert col in result.columns, f"缺少列: {col}"

    def test_top_n_respected(self, sample_pred_df):
        """测试每期选股数量不超过 top_n"""
        top_n = 20
        bt = SimpleBacktester(top_n=top_n)
        result = bt.run(sample_pred_df)
        assert (result['stock_count'] <= top_n).all(), \
            f"每期选股数量不应超过 {top_n}"

    def test_commission_deducted(self, sample_pred_df):
        """测试手续费扣除"""
        bt = SimpleBacktester(top_n=20, commission=0.001)
        result = bt.run(sample_pred_df)
        assert (result['net_return'] <= result['avg_return']).all(), \
            "扣费后净收益应不高于毛收益"

    def test_performance_metrics(self, sample_pred_df):
        """测试绩效指标计算"""
        bt = SimpleBacktester(top_n=20, hold_days=5)
        result = bt.run(sample_pred_df)
        metrics = bt.calc_performance(result)
        required_keys = [
            'total_return', 'annual_return', 'volatility',
            'sharpe_ratio', 'max_drawdown', 'win_rate'
        ]
        for key in required_keys:
            assert key in metrics, f"绩效指标缺少: {key}"
        assert 0 <= metrics['win_rate'] <= 1, "胜率应在 [0,1] 之间"
        assert metrics['max_drawdown'] <= 0, "最大回撤应为负值或0"

    def test_cumulative_return_monotone_logic(self, sample_pred_df):
        """测试累计收益计算逻辑：复利公式"""
        bt = SimpleBacktester(top_n=20)
        result = bt.run(sample_pred_df).reset_index(drop=True)
        expected = (1 + result['net_return']).cumprod() - 1
        pd.testing.assert_series_equal(
            result['cumulative_return'].round(8),
            expected.round(8),
            check_names=False
        )

    def test_empty_input(self):
        """测试空输入处理"""
        bt = SimpleBacktester(top_n=20)
        empty_df = pd.DataFrame(columns=['trade_date', 'code', 'pred_prob', 'future_5d_return'])
        result = bt.run(empty_df)
        assert result.empty, "空输入应返回空结果"

    def test_compare_with_benchmark(self, sample_pred_df):
        """测试基准对比功能"""
        bt = SimpleBacktester(top_n=20)
        result = bt.run(sample_pred_df)
        
        # 构造基准数据
        benchmark_df = pd.DataFrame({
            'trade_date': result['trade_date'],
            'benchmark_return': np.random.uniform(-0.02, 0.02, len(result))
        })
        
        compare_result = bt.compare_with_benchmark(result, benchmark_df)
        assert 'benchmark_cumulative' in compare_result.columns
        assert 'excess_return' in compare_result.columns
        assert 'excess_cumulative' in compare_result.columns