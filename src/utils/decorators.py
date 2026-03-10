# ============================================================
# 常用装饰器
# ============================================================
import time
import functools
import logging
from typing import Callable, Any, Tuple, Type
import pandas as pd

logger = logging.getLogger(__name__)


def retry(
    max_retries: int = 3,
    delay: float = 2.0,
    exceptions: Tuple[Type[Exception], ...] = (Exception,),
    backoff: float = 2.0
) -> Callable:
    """
    通用重试装饰器，支持指数退避
    用于 API 调用、数据库连接等不稳定操作
    
    Args:
        max_retries: 最大重试次数
        delay: 初始延迟（秒）
        exceptions: 需要捕获的异常类型
        backoff: 退避因子
    
    Returns:
        装饰器函数
    """
    def decorator(func: Callable) -> Callable:
        @functools.wraps(func)
        def wrapper(*args, **kwargs) -> Any:
            current_delay = delay
            for attempt in range(1, max_retries + 1):
                try:
                    return func(*args, **kwargs)
                except exceptions as e:
                    if attempt == max_retries:
                        logger.error(
                            f"[retry] {func.__name__} 失败，"
                            f"已重试 {max_retries} 次，最终错误: {e}"
                        )
                        raise
                    logger.warning(
                        f"[retry] {func.__name__} 第 {attempt} 次失败: {e}，"
                        f"{current_delay:.1f}s 后重试..."
                    )
                    time.sleep(current_delay)
                    current_delay *= backoff
        return wrapper
    return decorator


def timer(func: Callable) -> Callable:
    """函数执行计时装饰器"""
    @functools.wraps(func)
    def wrapper(*args, **kwargs) -> Any:
        start = time.time()
        result = func(*args, **kwargs)
        elapsed = time.time() - start
        logger.info(f"[timer] {func.__name__} 耗时 {elapsed:.3f}s")
        return result
    return wrapper


def log_dataframe(func: Callable) -> Callable:
    """
    DataFrame 输入输出日志装饰器
    自动记录函数输入输出的 DataFrame 规模
    """
    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        # 记录输入 DataFrame
        for i, arg in enumerate(args):
            if isinstance(arg, pd.DataFrame):
                logger.debug(
                    f"[{func.__name__}] 输入 DataFrame[{i}]: "
                    f"shape={arg.shape}"
                )
        
        result = func(*args, **kwargs)
        
        # 记录输出 DataFrame
        if isinstance(result, pd.DataFrame):
            logger.debug(
                f"[{func.__name__}] 输出 DataFrame: "
                f"shape={result.shape}"
            )
        return result
    return wrapper


def validate_dataframe(required_cols: list) -> Callable:
    """
    DataFrame 列校验装饰器
    用于函数入参校验，提前发现数据问题
    
    Args:
        required_cols: 必需的列名列表
    
    Returns:
        装饰器函数
    """
    def decorator(func: Callable) -> Callable:
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            for arg in args:
                if isinstance(arg, pd.DataFrame):
                    missing = [
                        c for c in required_cols
                        if c not in arg.columns
                    ]
                    if missing:
                        raise ValueError(
                            f"[{func.__name__}] DataFrame 缺少必要列: "
                            f"{missing}，当前列: {list(arg.columns)}"
                        )
            return func(*args, **kwargs)
        return wrapper
    return decorator