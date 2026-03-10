# ============================================================
# 数据质量检查框架
# 覆盖：完整性、唯一性、一致性、及时性四个维度
# ============================================================
import pandas as pd
from dataclasses import dataclass
from typing import List, Optional, Any
import logging

logger = logging.getLogger(__name__)


@dataclass
class DQResult:
    """数据质量检查结果"""
    table: str
    check_name: str
    passed: bool
    detail: str


class DataQualityChecker:
    """
    数据质量检查器
    覆盖：完整性、唯一性、一致性、及时性四个维度
    """
    
    def __init__(self, conn: Any = None):
        """
        初始化检查器
        
        Args:
            conn: 数据库连接（SQLAlchemy Engine 或 Spark Session）
        """
        self.conn = conn
        self.results: List[DQResult] = []
    
    def check_null_ratio(
        self, 
        table: str, 
        column: str, 
        threshold: float = 0.05
    ) -> bool:
        """
        完整性检查：空值比例不超过阈值
        
        Args:
            table: 表名
            column: 列名
            threshold: 空值比例阈值，默认 5%
        
        Returns:
            是否通过检查
        """
        sql = f"""
            SELECT
                COUNT(*) AS total,
                SUM(CASE WHEN {column} IS NULL THEN 1 ELSE 0 END) AS null_cnt,
                ROUND(
                    SUM(CASE WHEN {column} IS NULL THEN 1 ELSE 0 END) * 1.0
                    / NULLIF(COUNT(*), 0), 4
                ) AS null_ratio
            FROM {table}
        """
        
        try:
            if hasattr(self.conn, 'execute'):
                # SQLAlchemy
                result = pd.read_sql(sql, self.conn)
            else:
                # 假设是 DataFrame
                df = self.conn
                total = len(df)
                null_cnt = df[column].isna().sum()
                null_ratio = null_cnt / total if total > 0 else 0
                result = pd.DataFrame({
                    'total': [total],
                    'null_cnt': [null_cnt],
                    'null_ratio': [null_ratio]
                })
            
            null_ratio = result['null_ratio'].iloc[0]
            passed = null_ratio <= threshold
            
            self.results.append(DQResult(
                table=table,
                check_name=f"null_ratio:{column}",
                passed=passed,
                detail=f"null_ratio={null_ratio:.4f}, threshold={threshold}"
            ))
            
            if not passed:
                logger.warning(f"[DQ] {table}.{column} 空值率 {null_ratio:.2%} 超过阈值 {threshold:.2%}")
            
            return passed
            
        except Exception as e:
            logger.error(f"[DQ] 空值检查失败: {e}")
            self.results.append(DQResult(
                table=table,
                check_name=f"null_ratio:{column}",
                passed=False,
                detail=f"检查异常: {str(e)}"
            ))
            return False
    
    def check_duplicate(
        self, 
        table: str, 
        key_columns: List[str]
    ) -> bool:
        """
        唯一性检查：主键不存在重复
        
        Args:
            table: 表名
            key_columns: 主键列名列表
        
        Returns:
            是否通过检查
        """
        key_str = ", ".join(key_columns)
        sql = f"""
            SELECT COUNT(*) AS dup_cnt
            FROM (
                SELECT {key_str}, COUNT(*) AS cnt
                FROM {table}
                GROUP BY {key_str}
                HAVING COUNT(*) > 1
            ) t
        """
        
        try:
            if hasattr(self.conn, 'execute'):
                result = pd.read_sql(sql, self.conn)
            else:
                df = self.conn
                dup_cnt = df.duplicated(subset=key_columns).sum()
                result = pd.DataFrame({'dup_cnt': [dup_cnt]})
            
            dup_cnt = int(result['dup_cnt'].iloc[0])
            passed = dup_cnt == 0
            
            self.results.append(DQResult(
                table=table,
                check_name=f"duplicate:{key_str}",
                passed=passed,
                detail=f"duplicate_groups={dup_cnt}"
            ))
            
            if not passed:
                logger.warning(f"[DQ] {table} 主键 {key_str} 存在 {dup_cnt} 组重复")
            
            return passed
            
        except Exception as e:
            logger.error(f"[DQ] 重复检查失败: {e}")
            self.results.append(DQResult(
                table=table,
                check_name=f"duplicate:{key_str}",
                passed=False,
                detail=f"检查异常: {str(e)}"
            ))
            return False
    
    def check_price_validity(self, table: str) -> bool:
        """
        一致性检查：high >= close >= low > 0
        
        Args:
            table: 表名
        
        Returns:
            是否通过检查
        """
        sql = f"""
            SELECT COUNT(*) AS invalid_cnt
            FROM {table}
            WHERE high < close
               OR close < low
               OR low <= 0
               OR open <= 0
        """
        
        try:
            if hasattr(self.conn, 'execute'):
                result = pd.read_sql(sql, self.conn)
            else:
                df = self.conn
                invalid = df[
                    (df['high'] < df['close']) |
                    (df['close'] < df['low']) |
                    (df['low'] <= 0) |
                    (df['open'] <= 0)
                ]
                invalid_cnt = len(invalid)
                result = pd.DataFrame({'invalid_cnt': [invalid_cnt]})
            
            invalid_cnt = int(result['invalid_cnt'].iloc[0])
            passed = invalid_cnt == 0
            
            self.results.append(DQResult(
                table=table,
                check_name="price_validity",
                passed=passed,
                detail=f"invalid_rows={invalid_cnt}"
            ))
            
            if not passed:
                logger.warning(f"[DQ] {table} 存在 {invalid_cnt} 条价格异常记录")
            
            return passed
            
        except Exception as e:
            logger.error(f"[DQ] 价格有效性检查失败: {e}")
            self.results.append(DQResult(
                table=table,
                check_name="price_validity",
                passed=False,
                detail=f"检查异常: {str(e)}"
            ))
            return False
    
    def check_timeliness(
        self, 
        table: str, 
        date_col: str, 
        max_lag_days: int = 1
    ) -> bool:
        """
        及时性检查：最新数据不超过 N 日滞后
        
        Args:
            table: 表名
            date_col: 日期列名
            max_lag_days: 最大允许滞后天数
        
        Returns:
            是否通过检查
        """
        sql = f"""
            SELECT DATEDIFF(CURRENT_DATE, MAX({date_col})) AS lag_days
            FROM {table}
        """
        
        try:
            if hasattr(self.conn, 'execute'):
                result = pd.read_sql(sql, self.conn)
                lag_days = int(result['lag_days'].iloc[0])
            else:
                df = self.conn
                max_date = pd.to_datetime(df[date_col]).max()
                lag_days = (pd.Timestamp.now() - max_date).days
            
            passed = lag_days <= max_lag_days
            
            self.results.append(DQResult(
                table=table,
                check_name=f"timeliness:{date_col}",
                passed=passed,
                detail=f"lag_days={lag_days}, max_allowed={max_lag_days}"
            ))
            
            if not passed:
                logger.warning(f"[DQ] {table} 数据滞后 {lag_days} 天，超过阈值 {max_lag_days} 天")
            
            return passed
            
        except Exception as e:
            logger.error(f"[DQ] 及时性检查失败: {e}")
            self.results.append(DQResult(
                table=table,
                check_name=f"timeliness:{date_col}",
                passed=False,
                detail=f"检查异常: {str(e)}"
            ))
            return False
    
    def check_row_count(
        self,
        table: str,
        min_rows: int = 1,
        max_rows: Optional[int] = None
    ) -> bool:
        """
        行数检查：确保数据量在合理范围
        
        Args:
            table: 表名
            min_rows: 最小行数
            max_rows: 最大行数（可选）
        
        Returns:
            是否通过检查
        """
        sql = f"SELECT COUNT(*) AS row_count FROM {table}"
        
        try:
            if hasattr(self.conn, 'execute'):
                result = pd.read_sql(sql, self.conn)
            else:
                df = self.conn
                row_count = len(df)
                result = pd.DataFrame({'row_count': [row_count]})
            
            row_count = int(result['row_count'].iloc[0])
            
            passed = row_count >= min_rows
            if max_rows is not None:
                passed = passed and row_count <= max_rows
            
            detail = f"row_count={row_count}, min={min_rows}"
            if max_rows:
                detail += f", max={max_rows}"
            
            self.results.append(DQResult(
                table=table,
                check_name="row_count",
                passed=passed,
                detail=detail
            ))
            
            if not passed:
                logger.warning(f"[DQ] {table} 行数 {row_count} 不在预期范围内")
            
            return passed
            
        except Exception as e:
            logger.error(f"[DQ] 行数检查失败: {e}")
            self.results.append(DQResult(
                table=table,
                check_name="row_count",
                passed=False,
                detail=f"检查异常: {str(e)}"
            ))
            return False
    
    def report(self) -> pd.DataFrame:
        """
        输出检查报告
        
        Returns:
            检查结果 DataFrame
        """
        df = pd.DataFrame([r.__dict__ for r in self.results])
        
        total = len(df)
        passed = df['passed'].sum() if total > 0 else 0
        
        logger.info(f"[DQ] 检查完成: {passed}/{total} 通过")
        
        return df
    
    def get_failed_checks(self) -> List[DQResult]:
        """获取所有未通过的检查"""
        return [r for r in self.results if not r.passed]
    
    def all_passed(self) -> bool:
        """检查是否全部通过"""
        return all(r.passed for r in self.results)