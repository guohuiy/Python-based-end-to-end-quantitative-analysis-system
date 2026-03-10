# ============================================================
# 项目主入口
# ============================================================
import argparse
import logging
from datetime import datetime
import sys

# 添加项目路径
sys.path.insert(0, '.')

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(name)s - %(message)s'
)
logger = logging.getLogger(__name__)


def run_full_pipeline(trade_date: str):
    """本地全链路运行入口（开发/测试用）"""
    logger.info(f"====== A股数据分析平台启动 trade_date={trade_date} ======")
    
    # Step 1: 数据采集
    logger.info("[Step 1] 数据采集...")
    from src.ingestion.pipeline import run_daily_ingestion
    run_daily_ingestion(trade_date, max_workers=5, stock_limit=50)
    
    logger.info("====== 全链路完成 ======")


def run_ingest(trade_date: str):
    """仅运行数据采集"""
    from src.ingestion.pipeline import run_daily_ingestion
    run_daily_ingestion(trade_date, max_workers=5)


def run_train(trade_date: str):
    """运行模型训练"""
    logger.info("[Train] 模型训练模式启动...")
    from src.ml.feature_engineering import FeatureEngineer
    from src.ml.model_train import AStockModelTrainer
    import pandas as pd
    
    # 模拟数据
    import numpy as np
    np.random.seed(42)
    n = 1000
    df = pd.DataFrame({
        'code': ['000001'] * n,
        'trade_date': pd.date_range('2020-01-01', periods=n, freq='B'),
        'close': 10 + np.cumsum(np.random.randn(n) * 0.2),
        'volume': np.random.randint(1e6, 1e8, n),
        'pct_chg': np.random.randn(n) * 2,
        'pe_ttm': np.random.uniform(10, 50, n),
        'pb': np.random.uniform(1, 5, n),
        'roe': np.random.uniform(5, 25, n),
        'label': np.random.randint(0, 2, n),
        'future_return': np.random.randn(n) * 0.03,
    })
    
    fe = FeatureEngineer()
    X, y, feature_names = fe.build_feature_matrix(df)
    
    trainer = AStockModelTrainer(n_splits=3)
    trainer.train_all(X, y)
    trainer.save("models/")
    
    logger.info(f"[Train] 训练完成，最优模型: {trainer.best_model_name}")


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='A股数据分析平台')
    parser.add_argument('--date', type=str,
                        default=datetime.today().strftime('%Y-%m-%d'),
                        help='交易日期 YYYY-MM-DD')
    parser.add_argument('--mode', type=str, default='full',
                        choices=['full', 'ingest', 'train', 'predict'],
                        help='运行模式')
    args = parser.parse_args()
    
    if args.mode == 'full':
        run_full_pipeline(args.date)
    elif args.mode == 'ingest':
        run_ingest(args.date)
    elif args.mode == 'train':
        run_train(args.date)