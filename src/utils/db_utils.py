# ============================================================
# 数据库工具函数
# ============================================================
import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from contextlib import contextmanager
from typing import Optional
import logging

logger = logging.getLogger(__name__)


def get_engine(db_url: Optional[str] = None) -> Engine:
    """
    获取 SQLAlchemy Engine
    支持连接池配置，适合高频小查询场景
    
    Args:
        db_url: 数据库连接 URL，None 时从配置读取
    
    Returns:
        SQLAlchemy Engine 对象
    """
    if db_url is None:
        try:
            from config.settings import settings
            db_url = settings.db.pg_url
        except ImportError:
            db_url = "postgresql://astock_user:astock_pass@localhost:5432/astock"
    
    engine = create_engine(
        db_url,
        pool_size=5,           # 连接池大小
        max_overflow=10,       # 超出 pool_size 后最多新建连接数
        pool_timeout=30,       # 等待连接超时（秒）
        pool_recycle=3600,     # 连接回收时间（秒），防止数据库断开
        echo=False             # 不打印 SQL（生产环境关闭）
    )
    return engine


@contextmanager
def get_connection(engine: Engine):
    """
    数据库连接上下文管理器，自动提交/回滚
    
    Args:
        engine: SQLAlchemy Engine
    
    Yields:
        数据库连接
    """
    conn = engine.connect()
    try:
        yield conn
        conn.commit()
    except Exception as e:
        conn.rollback()
        logger.error(f"数据库操作失败，已回滚: {e}")
        raise
    finally:
        conn.close()


def safe_to_sql(
    df: pd.DataFrame,
    table_name: str,
    engine: Engine,
    schema: str = 'public',
    if_exists: str = 'append',
    chunksize: int = 5000,
    index: bool = False
) -> int:
    """
    安全写入 DataFrame 到数据库
    支持分批写入，自动记录写入行数
    
    Args:
        df: 要写入的 DataFrame
        table_name: 目标表名
        engine: SQLAlchemy Engine
        schema: 目标 schema
        if_exists: 存在时的行为
        chunksize: 批量写入大小
        index: 是否写入索引
    
    Returns:
        写入行数
    """
    if df.empty:
        logger.warning(
            f"[safe_to_sql] DataFrame 为空，跳过写入 {schema}.{table_name}"
        )
        return 0
    
    df.to_sql(
        name=table_name,
        con=engine,
        schema=schema,
        if_exists=if_exists,
        index=index,
        chunksize=chunksize,
        method='multi'         # 批量 INSERT，性能优于逐行
    )
    
    logger.info(
        f"[safe_to_sql] 写入 {schema}.{table_name} "
        f"完成，共 {len(df)} 行"
    )
    return len(df)


def read_sql_chunked(
    sql: str,
    engine: Engine,
    chunksize: int = 100000
) -> pd.DataFrame:
    """
    分块读取大表，避免内存溢出
    适用于 ADS 层全量数据加载场景
    
    Args:
        sql: SQL 查询语句
        engine: SQLAlchemy Engine
        chunksize: 每批读取行数
    
    Returns:
        合并后的 DataFrame
    """
    chunks = []
    total = 0
    
    for chunk in pd.read_sql(sql, engine, chunksize=chunksize):
        chunks.append(chunk)
        total += len(chunk)
        logger.debug(f"[read_sql_chunked] 已读取 {total} 行...")
    
    if not chunks:
        logger.warning("[read_sql_chunked] 查询返回空结果")
        return pd.DataFrame()
    
    df = pd.concat(chunks, ignore_index=True)
    logger.info(f"[read_sql_chunked] 共读取 {len(df)} 行")
    return df


def execute_sql_file(sql_file: str, engine: Engine) -> None:
    """
    执行 SQL 文件
    
    Args:
        sql_file: SQL 文件路径
        engine: SQLAlchemy Engine
    """
    with open(sql_file, 'r', encoding='utf-8') as f:
        sql = f.read()
    
    with get_connection(engine) as conn:
        # 分割多条 SQL 语句
        statements = [s.strip() for s in sql.split(';') if s.strip()]
        for stmt in statements:
            conn.execute(text(stmt))
    
    logger.info(f"[execute_sql] 执行完成: {sql_file}")