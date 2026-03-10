# ============================================================
# PySpark DWD 数据清洗转换
# ============================================================
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType
from pyspark.sql.dataframe import DataFrame
import logging

logger = logging.getLogger(__name__)


def create_spark_session(
    app_name: str = "AStock_DWD_Transform",
    master: str = "local[*]",
    hive_support: bool = False
) -> SparkSession:
    """
    创建 SparkSession
    
    Args:
        app_name: 应用名称
        master: Spark Master URL
        hive_support: 是否启用 Hive 支持
    
    Returns:
        SparkSession 对象
    """
    builder = SparkSession.builder \
        .appName(app_name) \
        .master(master) \
        .config("spark.sql.shuffle.partitions", "200") \
        .config("spark.driver.memory", "2g") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
    
    if hive_support:
        builder = builder \
            .config("spark.sql.warehouse.dir", "/user/hive/warehouse") \
            .config("hive.metastore.uris", "thrift://localhost:9083") \
            .enableHiveSupport()
    
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    logger.info(f"[Spark] Session 已创建: {app_name}")
    return spark


def build_dwd_daily_price(
    spark: SparkSession, 
    partition_date: str,
    input_path: str = "data/ods",
    output_path: str = "data/dwd"
) -> 'DataFrame':
    """
    ODS -> DWD：行情数据清洗
    - 处理空值、类型转换、涨跌幅标准化
    
    Args:
        spark: SparkSession 对象
        partition_date: 分区日期
        input_path: ODS 数据路径
        output_path: DWD 输出路径
    
    Returns:
        清洗后的 DataFrame
    """
    logger.info(f"[DWD] 开始清洗行情数据 dt={partition_date}")
    
    # 读取 ODS 数据
    df = spark.read.parquet(f"{input_path}/ods/daily_price/dt={partition_date}")
    
    # 数据清洗
    df_clean = df \
        .filter(F.col("close").isNotNull()) \
        .filter(F.col("volume").cast(LongType()) > 0) \
        .withColumn("open",   F.col("open").cast(DoubleType())) \
        .withColumn("high",   F.col("high").cast(DoubleType())) \
        .withColumn("low",    F.col("low").cast(DoubleType())) \
        .withColumn("close",  F.col("close").cast(DoubleType())) \
        .withColumn("volume", F.col("volume").cast(LongType())) \
        .withColumn("amount", F.col("amount").cast(DoubleType())) \
        .withColumn("pct_chg", F.col("pctChg").cast(DoubleType())) \
        .withColumn("trade_date", F.to_date(F.col("date"), "yyyy-MM-dd")) \
        .withColumn("code", F.regexp_replace(F.col("code"), "sh\\.", "")) \
        .withColumn("code", F.regexp_replace(F.col("code"), "sz\\.", "")) \
        .withColumn("market", 
            F.when(F.col("code").startswith("6"), "上交所")
             .when(F.col("code").startswith("0"), "深交所")
             .when(F.col("code").startswith("3"), "创业板")
             .when(F.col("code").startswith("688"), "科创板")
             .otherwise("其他")
        ) \
        .drop("pctChg", "date") \
        .dropDuplicates(["code", "trade_date"])
    
    # 添加 ETL 审计字段
    df_clean = df_clean \
        .withColumn("etl_time", F.current_timestamp()) \
        .withColumn("etl_date", F.current_date())
    
    # 写入 DWD 分区
    output_full_path = f"{output_path}/dwd_stock_daily_price"
    df_clean.write \
        .mode("overwrite") \
        .partitionBy("trade_date") \
        .parquet(output_full_path)
    
    count = df_clean.count()
    logger.info(f"[DWD] daily_price 清洗完成: {count} 行")
    return df_clean


def build_dwd_stock_info(
    spark: SparkSession,
    partition_date: str,
    input_path: str = "data/ods",
    output_path: str = "data/dwd"
) -> 'DataFrame':
    """
    ODS -> DWD：股票信息清洗
    
    Args:
        spark: SparkSession 对象
        partition_date: 分区日期
        input_path: ODS 数据路径
        output_path: DWD 输出路径
    
    Returns:
        清洗后的 DataFrame
    """
    logger.info(f"[DWD] 开始清洗股票信息 dt={partition_date}")
    
    df = spark.read.parquet(f"{input_path}/ods/stock_info/dt={partition_date}")
    
    df_clean = df \
        .withColumnRenamed("stock_code", "code") \
        .withColumnRenamed("stock_name", "name") \
        .withColumn("is_active", F.lit(True)) \
        .withColumn("etl_time", F.current_timestamp())
    
    output_full_path = f"{output_path}/dwd_stock_info"
    df_clean.write.mode("overwrite").parquet(output_full_path)
    
    logger.info(f"[DWD] stock_info 清洗完成: {df_clean.count()} 行")
    return df_clean


def build_dwd_financial(
    spark: SparkSession,
    partition_date: str,
    input_path: str = "data/ods",
    output_path: str = "data/dwd"
) -> 'DataFrame':
    """
    ODS -> DWD：财务数据清洗
    
    Args:
        spark: SparkSession 对象
        partition_date: 分区日期
        input_path: ODS 数据路径
        output_path: DWD 输出路径
    
    Returns:
        清洗后的 DataFrame
    """
    logger.info(f"[DWD] 开始清洗财务数据 dt={partition_date}")
    
    try:
        df = spark.read.parquet(f"{input_path}/ods/financial/dt={partition_date}")
    except Exception as e:
        logger.warning(f"[DWD] 财务数据不存在: {e}")
        return None
    
    # 清洗和标准化
    df_clean = df \
        .withColumn("pe_ttm", F.col("pe_ttm").cast(DoubleType())) \
        .withColumn("pb", F.col("pb").cast(DoubleType())) \
        .withColumn("roe", F.col("roe").cast(DoubleType())) \
        .withColumn("etl_time", F.current_timestamp())
    
    output_full_path = f"{output_path}/dwd_stock_financial"
    df_clean.write.mode("overwrite").parquet(output_full_path)
    
    logger.info(f"[DWD] financial 清洗完成: {df_clean.count()} 行")
    return df_clean


def run_dwd_transform(
    partition_date: str,
    input_path: str = "data/ods",
    output_path: str = "data/dwd"
) -> dict:
    """
    运行完整的 DWD 清洗流程
    
    Args:
        partition_date: 分区日期
        input_path: ODS 数据路径
        output_path: DWD 输出路径
    
    Returns:
        处理统计信息
    """
    logger.info(f"====== 开始 DWD 清洗 dt={partition_date} ======")
    
    spark = create_spark_session(app_name="AStock_DWD_Transform")
    
    stats = {
        'partition_date': partition_date,
        'daily_price_count': 0,
        'stock_info_count': 0,
        'financial_count': 0
    }
    
    try:
        # 行情数据
        df_price = build_dwd_daily_price(spark, partition_date, input_path, output_path)
        stats['daily_price_count'] = df_price.count()
        
        # 股票信息
        df_info = build_dwd_stock_info(spark, partition_date, input_path, output_path)
        stats['stock_info_count'] = df_info.count()
        
        # 财务数据（可选）
        df_fin = build_dwd_financial(spark, partition_date, input_path, output_path)
        if df_fin:
            stats['financial_count'] = df_fin.count()
        
    except Exception as e:
        logger.error(f"[DWD] 清洗失败: {e}")
        raise
    finally:
        spark.stop()
    
    logger.info("====== DWD 清洗完成 ======")
    logger.info(f"  行情: {stats['daily_price_count']}")
    logger.info(f"  股票: {stats['stock_info_count']}")
    logger.info(f"  财务: {stats['financial_count']}")
    
    return stats