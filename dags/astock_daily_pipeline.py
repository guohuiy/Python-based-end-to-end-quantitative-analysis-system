# ============================================================
# Airflow DAG：A股数据每日全链路调度
# 采集 -> 清洗 -> 指标 -> ML预测
# ============================================================
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import timedelta
import pendulum

# ── DAG 全局配置 ─────────────────────────────────────────────
default_args = {
    'owner':            'data_team',
    'depends_on_past':  False,
    'retries':          2,
    'retry_delay':      timedelta(minutes=5),
    'email_on_failure': True,
    'email':            ['data-alert@yourcompany.com'],
}

with DAG(
    dag_id='astock_daily_pipeline',
    default_args=default_args,
    description='A股数据每日全链路调度：采集->清洗->指标->ML预测',
    schedule_interval='30 17 * * 1-5',  # 工作日17:30（收盘后）
    start_date=pendulum.datetime(2024, 1, 1, tz='Asia/Shanghai'),
    catchup=False,
    tags=['astock', 'production'],
    max_active_runs=1,
) as dag:

    # ── Task 1：采集行情数据 ──────────────────────────────────
    def task_ingest_price(**context):
        import sys
        sys.path.insert(0, '/opt/airflow/src')
        from ingestion.pipeline import run_daily_ingestion
        trade_date = context['ds']
        run_daily_ingestion(trade_date, max_workers=5, stock_limit=100)

    t1_ingest_price = PythonOperator(
        task_id='ingest_daily_price',
        python_callable=task_ingest_price,
        provide_context=True,
    )

    # ── Task 2：采集财务数据（每季度一次）─────────
    def task_ingest_finance(**context):
        import sys
        sys.path.insert(0, '/opt/airflow/src')
        from ingestion.pipeline import run_financial_ingestion
        trade_date = context['ds']
        month = int(trade_date[5:7])
        # 只在财报季（4/8/10月）采集
        if month in [4, 8, 10]:
            run_financial_ingestion(trade_date, max_workers=3)
        else:
            print(f"[INFO] {trade_date} 非财报季，跳过财务数据采集")

    t2_ingest_finance = PythonOperator(
        task_id='ingest_financial_data',
        python_callable=task_ingest_finance,
        provide_context=True,
    )

    # ── Task 3：数据质量检查 ──────────────────────────────────
    def task_dq_check(**context):
        import sys
        sys.path.insert(0, '/opt/airflow/src')
        from quality.dq_check import DataQualityChecker
        from sqlalchemy import create_engine
        
        engine = create_engine(
            'postgresql://astock_user:astock_pass@postgres:5432/astock'
        )
        checker = DataQualityChecker(conn=engine)
        
        # 检查空值
        checker.check_null_ratio('dwd.dwd_stock_daily_price', 'close', 0.01)
        checker.check_null_ratio('dwd.dwd_stock_daily_price', 'volume', 0.01)
        
        # 检查重复
        checker.check_duplicate('dwd.dwd_stock_daily_price', ['code', 'trade_date'])
        
        # 检查价格有效性
        checker.check_price_validity('dwd.dwd_stock_daily_price')
        
        # 检查及时性
        checker.check_timeliness('dwd.dwd_stock_daily_price', 'trade_date', 1)
        
        report = checker.report()
        failed = report[~report['passed']]
        
        if len(failed) > 0:
            raise ValueError(
                f"[DQ FAILED] {len(failed)} checks failed:\n{failed.to_string()}"
            )
        
        print(f"[DQ PASSED] All {len(report)} checks passed")

    t3_dq_check = PythonOperator(
        task_id='data_quality_check',
        python_callable=task_dq_check,
        provide_context=True,
    )

    # ── Task 4：Spark DWD 清洗 ─────────────────────────────
    t4_spark_dwd = BashOperator(
        task_id='spark_dwd_transform',
        bash_command="""
            cd /opt/airflow && \
            python -c "
import sys
sys.path.insert(0, 'src')
from bigdata.dwd_transform import run_dwd_transform
run_dwd_transform('{{ ds }}')
"
        """,
    )

    # ── Task 5：计算技术指标 ────────────────────────────────
    t5_dws_indicators = BashOperator(
        task_id='dws_technical_indicators',
        bash_command="""
            psql -h postgres -U astock_user -d astock \
                -v start_date="'{{ ds }}'" \
                -f /opt/airflow/sql/dws/dws_technical_indicators.sql
        """,
    )

    # ── Task 6：生成 ADS 因子宽表 ────────────────────────────
    t6_ads_wide = BashOperator(
        task_id='build_ads_factor_wide_table',
        bash_command="""
            psql -h postgres -U astock_user -d astock \
                -v start_date="'{{ ds }}'" \
                -f /opt/airflow/sql/ads/ads_stock_factor_wide_table.sql
        """,
    )

    # ── Task 7：ML 模型推理（批量预测今日选股）───────────────
    def task_ml_inference(**context):
        import sys
        sys.path.insert(0, '/opt/airflow/src')
        import joblib
        import pandas as pd
        from sqlalchemy import create_engine
        from ml.feature_engineering import FeatureEngineer
        
        trade_date = context['ds']
        engine = create_engine(
            'postgresql://astock_user:astock_pass@postgres:5432/astock'
        )
        
        # 加载当天数据
        df = pd.read_sql(f"""
            SELECT * FROM ads.ads_stock_factor_wide
            WHERE trade_date = '{trade_date}'
        """, engine)
        
        if df.empty:
            print(f"[ML] {trade_date} 无数据，跳过预测")
            return
        
        # 特征工程
        fe = FeatureEngineer()
        X, _, feature_cols = fe.build_feature_matrix(df, add_labels=False)
        
        # 加载模型并预测
        model = joblib.load("/opt/airflow/models/best_model.pkl")
        df['pred_prob'] = model.predict_proba(X)[:, 1]
        df['pred_label'] = model.predict(X)
        
        # 写入预测结果表
        df[['code', 'trade_date', 'pred_prob', 'pred_label']].to_sql(
            'ads_stock_prediction',
            engine,
            schema='ads',
            if_exists='append',
            index=False
        )
        
        print(f"[ML] {trade_date} 预测完成，共 {len(df)} 条记录")

    t7_ml_inference = PythonOperator(
        task_id='ml_model_inference',
        python_callable=task_ml_inference,
        provide_context=True,
    )

    # ── Task 8：生成每日报告 ──────────────────────────────────
    def task_generate_report(**context):
        import sys
        sys.path.insert(0, '/opt/airflow/src')
        from analysis.report_generator import DailyReportGenerator
        from sqlalchemy import create_engine
        
        trade_date = context['ds']
        engine = create_engine(
            'postgresql://astock_user:astock_pass@postgres:5432/astock'
        )
        
        generator = DailyReportGenerator(engine)
        generator.run(trade_date)
        
        print(f"[Report] {trade_date} 报告生成完成")

    t8_report = PythonOperator(
        task_id='generate_daily_report',
        python_callable=task_generate_report,
        provide_context=True,
    )

    # ── 依赖关系 ──────────────────────────────────────────────
    [t1_ingest_price, t2_ingest_finance] >> t3_dq_check
    t3_dq_check >> t4_spark_dwd >> t5_dws_indicators >> t6_ads_wide
    t6_ads_wide >> t7_ml_inference >> t8_report