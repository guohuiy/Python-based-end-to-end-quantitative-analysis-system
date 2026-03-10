# ============================================================
# 数据质量检查单元测试
# ============================================================
import pytest
import pandas as pd
from unittest.mock import MagicMock, patch
from src.quality.dq_check import DataQualityChecker


@pytest.fixture
def mock_conn():
    return MagicMock()


class TestDataQualityChecker:
    def test_null_ratio_pass(self, mock_conn):
        """空值率低于阈值时应通过"""
        mock_conn.execute = MagicMock()
        with patch('pandas.read_sql', return_value=pd.DataFrame({
            'total': [1000], 'null_cnt': [3], 'null_ratio': [0.003]
        })):
            checker = DataQualityChecker(mock_conn)
            result = checker.check_null_ratio('test_table', 'close', 0.05)
            assert result

    def test_null_ratio_fail(self, mock_conn):
        """空值率超过阈值时应失败"""
        with patch('pandas.read_sql', return_value=pd.DataFrame({
            'total': [1000], 'null_cnt': [80], 'null_ratio': [0.08]
        })):
            checker = DataQualityChecker(mock_conn)
            result = checker.check_null_ratio('test_table', 'close', 0.05)
            assert not result

    def test_duplicate_check_pass(self, mock_conn):
        """无重复时通过"""
        with patch('pandas.read_sql', return_value=pd.DataFrame({'dup_cnt': [0]})):
            checker = DataQualityChecker(mock_conn)
            result = checker.check_duplicate('test_table', ['code', 'trade_date'])
            assert result is True

    def test_duplicate_check_fail(self, mock_conn):
        """存在重复时失败"""
        with patch('pandas.read_sql', return_value=pd.DataFrame({'dup_cnt': [5]})):
            checker = DataQualityChecker(mock_conn)
            result = checker.check_duplicate('test_table', ['code', 'trade_date'])
            assert result is False

    def test_price_validity_pass(self, mock_conn):
        """价格一致性检查通过"""
        with patch('pandas.read_sql', return_value=pd.DataFrame({'invalid_cnt': [0]})):
            checker = DataQualityChecker(mock_conn)
            result = checker.check_price_validity('test_table')
            assert result is True

    def test_price_validity_fail(self, mock_conn):
        """价格一致性检查失败"""
        with patch('pandas.read_sql', return_value=pd.DataFrame({'invalid_cnt': [10]})):
            checker = DataQualityChecker(mock_conn)
            result = checker.check_price_validity('test_table')
            assert result is False

    def test_timeliness_pass(self, mock_conn):
        """及时性检查通过"""
        with patch('pandas.read_sql', return_value=pd.DataFrame({'lag_days': [0]})):
            checker = DataQualityChecker(mock_conn)
            result = checker.check_timeliness('test_table', 'trade_date', 1)
            assert result is True

    def test_timeliness_fail(self, mock_conn):
        """及时性检查失败"""
        with patch('pandas.read_sql', return_value=pd.DataFrame({'lag_days': [3]})):
            checker = DataQualityChecker(mock_conn)
            result = checker.check_timeliness('test_table', 'trade_date', 1)
            assert result is False

    def test_report_format(self, mock_conn):
        """报告输出格式验证"""
        with patch('pandas.read_sql', side_effect=[
            pd.DataFrame({'total': [100], 'null_cnt': [1], 'null_ratio': [0.01]}),
            pd.DataFrame({'dup_cnt': [0]}),
        ]):
            checker = DataQualityChecker(mock_conn)
            checker.check_null_ratio('t', 'close')
            checker.check_duplicate('t', ['code', 'date'])
            report = checker.report()
            assert isinstance(report, pd.DataFrame)
            assert 'passed' in report.columns
            assert len(report) == 2

    def test_multiple_checks_accumulate(self, mock_conn):
        """多次检查应累积结果"""
        with patch('pandas.read_sql', side_effect=[
            pd.DataFrame({'total': [100], 'null_cnt': [1], 'null_ratio': [0.01]}),
            pd.DataFrame({'total': [100], 'null_cnt': [0], 'null_ratio': [0.0]}),
            pd.DataFrame({'dup_cnt': [0]}),
        ]):
            checker = DataQualityChecker(mock_conn)
            checker.check_null_ratio('t', 'close')
            checker.check_null_ratio('t', 'volume')
            checker.check_duplicate('t', ['code', 'date'])
            assert len(checker.results) == 3