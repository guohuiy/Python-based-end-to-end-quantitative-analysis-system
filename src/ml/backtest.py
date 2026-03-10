# ============================================================
# 策略回测框架
# 基于模型预测概率，每期选 TopN 股票等权买入
# ============================================================
import pandas as pd
import numpy as np
from typing import Dict, Optional, Tuple
import logging

logger = logging.getLogger(__name__)


class SimpleBacktester:
    """
    简单回测框架
    基于模型预测概率，每期选 TopN 股票等权买入，持有 N 日后卖出
    """
    
    def __init__(
        self, 
        top_n: int = 20, 
        hold_days: int = 5,
        commission: float = 0.001
    ):
        """
        初始化回测器
        
        Args:
            top_n: 每期选股数量
            hold_days: 持有天数
            commission: 单边手续费率
        """
        self.top_n = top_n
        self.hold_days = hold_days
        self.commission = commission
    
    def run(self, df_pred: pd.DataFrame) -> pd.DataFrame:
        """
        运行回测
        
        Args:
            df_pred: 需包含列 trade_date, code, pred_prob, future_return
        
        Returns:
            回测结果 DataFrame
        """
        results = []
        
        for date, group in df_pred.groupby('trade_date'):
            # 按预测概率降序选 TopN 股票
            top_stocks = group.nlargest(self.top_n, 'pred_prob')
            
            # 计算平均收益
            avg_return = top_stocks['future_5d_return'].mean()
            
            # 扣除手续费（双边）
            net_return = avg_return - self.commission * 2
            
            results.append({
                'trade_date': date,
                'avg_return': avg_return,
                'net_return': net_return,
                'stock_count': len(top_stocks),
                'selected_codes': ','.join(top_stocks['code'].tolist())
            })
        
        if not results:
            return pd.DataFrame(columns=[
                'trade_date', 'avg_return', 'net_return', 'stock_count', 'selected_codes', 'cumulative_return'
            ])
        df_result = pd.DataFrame(results).sort_values('trade_date')
        
        # 计算累计收益
        df_result['cumulative_return'] = (
            (1 + df_result['net_return']).cumprod() - 1
        )
        
        logger.info(f"[Backtest] 回测完成，共 {len(df_result)} 个周期")
        return df_result
    
    def calc_performance(self, df_result: pd.DataFrame) -> Dict[str, float]:
        """
        计算策略绩效指标
        
        Args:
            df_result: 回测结果 DataFrame
        
        Returns:
            绩效指标字典
        """
        if df_result.empty:
            return {}
        
        returns = df_result['net_return']
        periods_per_year = 252 / self.hold_days  # 年化换算
        
        total_return = df_result['cumulative_return'].iloc[-1]
        annual_return = (
            (1 + total_return) ** (periods_per_year / len(returns)) - 1
            if len(returns) > 0 else 0
        )
        volatility = returns.std() * np.sqrt(periods_per_year)
        sharpe_ratio = (annual_return - 0.03) / volatility if volatility > 0 else 0
        max_drawdown = self._calc_max_drawdown(df_result['cumulative_return'])
        win_rate = (returns > 0).mean()
        
        return {
            'total_return': round(total_return, 4),
            'annual_return': round(annual_return, 4),
            'volatility': round(volatility, 4),
            'sharpe_ratio': round(sharpe_ratio, 4),
            'max_drawdown': round(max_drawdown, 4),
            'win_rate': round(win_rate, 4),
        }
    
    def _calc_max_drawdown(self, cumulative: pd.Series) -> float:
        """
        计算最大回撤
        
        Args:
            cumulative: 累计收益序列
        
        Returns:
            最大回撤值
        """
        rolling_max = (1 + cumulative).cummax()
        drawdown = (1 + cumulative) / rolling_max - 1
        return drawdown.min()
    
    def compare_with_benchmark(
        self, 
        df_result: pd.DataFrame, 
        df_benchmark: pd.DataFrame
    ) -> pd.DataFrame:
        """
        与基准（如沪深300）对比
        
        Args:
            df_result: 回测结果
            df_benchmark: 基准收益，需包含 trade_date, benchmark_return
        
        Returns:
            对比结果 DataFrame
        """
        df = df_result.merge(df_benchmark, on='trade_date', how='left')
        
        df['benchmark_cumulative'] = (
            (1 + df['benchmark_return'].fillna(0)).cumprod() - 1
        )
        
        df['excess_return'] = df['net_return'] - df['benchmark_return'].fillna(0)
        df['excess_cumulative'] = (
            (1 + df['excess_return']).cumprod() - 1
        )
        
        return df
    
    def plot_performance(
        self, 
        df_result: pd.DataFrame,
        save_path: Optional[str] = None
    ) -> None:
        """
        绘制绩效图表
        
        Args:
            df_result: 回测结果
            save_path: 保存路径（可选）
        """
        try:
            import matplotlib.pyplot as plt
            
            fig, axes = plt.subplots(2, 1, figsize=(12, 8))
            
            # 累计收益曲线
            axes[0].plot(
                pd.to_datetime(df_result['trade_date']),
                df_result['cumulative_return'] * 100,
                color='#E74C3C', lw=2, label='选股策略'
            )
            axes[0].set_title('累计收益率（%）')
            axes[0].set_ylabel('收益率（%）')
            axes[0].legend()
            axes[0].grid(True, alpha=0.3)
            
            # 每期收益
            colors = ['#2ECC71' if r >= 0 else '#E74C3C' 
                      for r in df_result['net_return']]
            axes[1].bar(
                pd.to_datetime(df_result['trade_date']),
                df_result['net_return'] * 100,
                color=colors, alpha=0.7, width=3
            )
            axes[1].axhline(y=0, color='black', linewidth=0.8)
            axes[1].set_title('每期净收益（%）')
            axes[1].set_ylabel('收益率（%）')
            axes[1].grid(True, alpha=0.3)
            
            plt.tight_layout()
            
            if save_path:
                plt.savefig(save_path, dpi=150, bbox_inches='tight')
                logger.info(f"[Backtest] 图表已保存: {save_path}")
            
            plt.close()
            
        except ImportError:
            logger.warning("[Backtest] matplotlib 未安装，跳过绘图")


def run_backtest_with_model(
    df: pd.DataFrame,
    model,
    feature_cols: list,
    top_n: int = 20,
    hold_days: int = 5
) -> Tuple[pd.DataFrame, Dict[str, float]]:
    """
    使用模型运行完整回测
    
    Args:
        df: 包含特征的数据
        model: 训练好的模型
        feature_cols: 特征列名
        top_n: 选股数量
        hold_days: 持有天数
    
    Returns:
        (回测结果, 绩效指标)
    """
    # 准备特征
    X = df[feature_cols].fillna(0).values
    
    # 预测
    pred_prob = model.predict_proba(X)[:, 1]
    
    # 构建回测数据
    df_pred = df[['trade_date', 'code', 'future_5d_return']].copy()
    df_pred['pred_prob'] = pred_prob
    df_pred = df_pred.rename(columns={'future_5d_return': 'future_return'})
    
    # 运行回测
    backtester = SimpleBacktester(top_n=top_n, hold_days=hold_days)
    df_result = backtester.run(df_pred)
    metrics = backtester.calc_performance(df_result)
    
    return df_result, metrics