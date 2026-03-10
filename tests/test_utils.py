# ============================================================
# 工具函数单元测试
# ============================================================
import pytest
import time
import pandas as pd
from unittest.mock import patch, MagicMock
from src.utils.decorators import (
    retry, validate_dataframe
)


class TestRetryDecorator:
    def test_success_on_first_try(self):
        """第一次调用成功，不触发重试"""
        call_count = 0

        @retry(max_retries=3, delay=0)
        def success_func():
            nonlocal call_count
            call_count += 1
            return 'ok'

        result = success_func()
        assert result == 'ok'
        assert call_count == 1

    def test_retry_on_failure(self):
        """前两次失败，第三次成功"""
        call_count = 0

        @retry(max_retries=3, delay=0)
        def flaky_func():
            nonlocal call_count
            call_count += 1
            if call_count < 3:
                raise ConnectionError("模拟连接失败")
            return 'recovered'

        result = flaky_func()
        assert result == 'recovered'
        assert call_count == 3

    def test_raise_after_max_retries(self):
        """超过最大重试次数后抛出异常"""
        @retry(max_retries=2, delay=0)
        def always_fail():
            raise ValueError("始终失败")

        with pytest.raises(ValueError, match="始终失败"):
            always_fail()

    def test_only_catch_specified_exceptions(self):
        """只捕获指定异常类型，其他异常直接抛出"""
        @retry(max_retries=3, delay=0, exceptions=(ConnectionError,))
        def wrong_exception():
            raise ValueError("不在捕获范围内")

        with pytest.raises(ValueError):
            wrong_exception()


class TestValidateDataframeDecorator:
    def test_pass_with_all_columns(self):
        """所有必要列都存在时通过"""
        @validate_dataframe(required_cols=['code', 'trade_date', 'close'])
        def process(df):
            return df

        df = pd.DataFrame({
            'code': ['000001'],
            'trade_date': ['2024-01-01'],
            'close': [10.0]
        })
        result = process(df)
        assert result is not None

    def test_fail_with_missing_columns(self):
        """缺少必要列时抛出 ValueError"""
        @validate_dataframe(required_cols=['code', 'trade_date', 'close'])
        def process(df):
            return df

        df = pd.DataFrame({'code': ['000001']})
        with pytest.raises(ValueError, match="缺少必要列"):
            process(df)


class TestPipelineTimer:
    def test_timer_context_manager(self):
        """PipelineTimer 上下文管理器正常运行"""
        from src.utils.logger import PipelineTimer

        with PipelineTimer('test_pipeline') as pt:
            time.sleep(0.01)
            pt.record('step_1', 0.01)

        assert 'step_1' in pt.steps
        assert pt.steps['step_1'] == 0.01

    def test_timer_does_not_swallow_exception(self):
        """PipelineTimer 不吞掉内部异常"""
        from src.utils.logger import PipelineTimer

        with pytest.raises(RuntimeError, match="测试异常"):
            with PipelineTimer('error_pipeline'):
                raise RuntimeError("测试异常")


class TestDbUtils:
    def test_safe_to_sql_empty_df(self):
        """空 DataFrame 不执行写入，返回 0"""
        from src.utils.db_utils import safe_to_sql

        mock_engine = MagicMock()
        df = pd.DataFrame()
        result = safe_to_sql(df, 'test_table', mock_engine)
        assert result == 0
        mock_engine.connect.assert_not_called()

    def test_read_sql_chunked_empty(self):
        """查询返回空时返回空 DataFrame"""
        from src.utils.db_utils import read_sql_chunked

        mock_engine = MagicMock()
        with patch('pandas.read_sql', return_value=iter([])):
            df = read_sql_chunked("SELECT 1", mock_engine)

        assert isinstance(df, pd.DataFrame)
        assert df.empty