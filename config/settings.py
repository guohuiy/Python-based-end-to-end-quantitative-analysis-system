# ============================================================
# 全局配置管理（pydantic）
# ============================================================
try:
    from pydantic_settings import BaseSettings
    from pydantic import Field
except ImportError:
    from pydantic import BaseSettings, Field
from typing import Optional


class DatabaseSettings(BaseSettings):
    """数据库连接配置"""
    pg_host:     str = Field('localhost',   env='PG_HOST')
    pg_port:     int = Field(5432,          env='PG_PORT')
    pg_user:     str = Field('astock_user', env='PG_USER')
    pg_password: str = Field('changeme',    env='PG_PASSWORD')
    pg_database: str = Field('astock',      env='PG_DATABASE')

    @property
    def pg_url(self) -> str:
        return (f"postgresql://{self.pg_user}:{self.pg_password}"
                f"@{self.pg_host}:{self.pg_port}/{self.pg_database}")


class SparkSettings(BaseSettings):
    """Spark 集群配置"""
    master:              str = Field('local[*]',   env='SPARK_MASTER')
    deploy_mode:         str = Field('client',     env='SPARK_DEPLOY_MODE')
    num_executors:       int = Field(4,            env='SPARK_EXECUTORS')
    executor_memory:     str = Field('4g',         env='SPARK_EXECUTOR_MEMORY')
    executor_cores:      int = Field(2,            env='SPARK_EXECUTOR_CORES')
    shuffle_partitions:  int = Field(200,          env='SPARK_SHUFFLE_PARTITIONS')


class HiveSettings(BaseSettings):
    """Hive 配置"""
    metastore_uri: str = Field('thrift://localhost:9083', env='HIVE_METASTORE_URI')
    warehouse_dir: str = Field('/user/hive/warehouse',    env='HIVE_WAREHOUSE_DIR')


class HDFSSettings(BaseSettings):
    """HDFS 配置"""
    namenode:    str = Field('hdfs://namenode:9000', env='HDFS_NAMENODE')
    base_path:   str = Field('/data/astock',         env='HDFS_BASE_PATH')
    ods_path:    str = Field('/data/astock/ods',     env='HDFS_ODS_PATH')
    dwd_path:    str = Field('/data/astock/dwd',     env='HDFS_DWD_PATH')


class MLSettings(BaseSettings):
    """机器学习配置"""
    model_dir:        str   = Field('models/',   env='ML_MODEL_DIR')
    top_n_stocks:     int   = Field(20,          env='ML_TOP_N')
    hold_days:        int   = Field(5,           env='ML_HOLD_DAYS')
    train_start_date: str   = Field('2018-01-01',env='ML_TRAIN_START')
    min_auc_threshold:float = Field(0.55,        env='ML_MIN_AUC')
    commission:       float = Field(0.001,       env='ML_COMMISSION')


class TableauSettings(BaseSettings):
    """Tableau 配置"""
    server_url:  str           = Field('', env='TABLEAU_SERVER_URL')
    username:    str           = Field('', env='TABLEAU_USERNAME')
    password:    str           = Field('', env='TABLEAU_PASSWORD')
    site_id:     str           = Field('', env='TABLEAU_SITE_ID')
    project_name:str           = Field('AStock', env='TABLEAU_PROJECT')


class AppSettings(BaseSettings):
    """应用全局配置"""
    db:      DatabaseSettings = DatabaseSettings()
    spark:   SparkSettings    = SparkSettings()
    hive:    HiveSettings     = HiveSettings()
    hdfs:    HDFSSettings     = HDFSSettings()
    ml:      MLSettings       = MLSettings()
    tableau: TableauSettings  = TableauSettings()
    
    # 全局开关
    enable_dq_check:      bool = Field(True,  env='ENABLE_DQ_CHECK')
    enable_ml_inference:  bool = Field(True,  env='ENABLE_ML_INFERENCE')
    enable_tableau_push:  bool = Field(True,  env='ENABLE_TABLEAU_PUSH')
    log_level:            str  = Field('INFO',env='LOG_LEVEL')
    env:                  str  = Field('dev', env='APP_ENV')  # dev/staging/prod

    class Config:
        env_file = '.env'
        env_file_encoding = 'utf-8'


# 全局单例
settings = AppSettings()