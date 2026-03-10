# ============================================================
# 每日选股报告生成器
# ============================================================
import pandas as pd
from sqlalchemy.engine import Engine
from pathlib import Path
from datetime import datetime
from typing import Tuple
import logging

logger = logging.getLogger(__name__)


class DailyReportGenerator:
    """
    每日选股报告生成器
    输出 Markdown 文本报告
    """
    
    def __init__(self, engine: Engine, report_dir: str = 'reports/daily/'):
        """
        初始化报告生成器
        
        Args:
            engine: 数据库连接
            report_dir: 报告输出目录
        """
        self.engine = engine
        self.report_dir = Path(report_dir)
        self.report_dir.mkdir(parents=True, exist_ok=True)
    
    def load_today_data(self, trade_date: str) -> dict:
        """
        加载当日所有必要数据
        
        Args:
            trade_date: 交易日期
        
        Returns:
            数据字典
        """
        # 今日预测结果 Top30
        df_top = pd.read_sql(f"""
            SELECT
                p.code,
                s.stock_name,
                f.sw_industry_level1,
                f.close,
                f.pct_chg,
                f.pe_ttm,
                f.pb,
                f.roe,
                f.market_cap_level,
                f.fund_hold_ratio,
                p.pred_prob
            FROM ads.ads_stock_prediction p
            JOIN ads.ads_stock_factor_wide f
                ON p.code = f.code AND p.trade_date = f.trade_date
            JOIN dwd.dwd_stock_info s
                ON p.code = s.code
            WHERE p.trade_date = '{trade_date}'
            ORDER BY p.pred_prob DESC
            LIMIT 30
        """, self.engine)
        
        # 今日行业涨跌
        df_industry = pd.read_sql(f"""
            SELECT
                sw_industry_level1,
                COUNT(DISTINCT code)                        AS stock_count,
                AVG(pct_chg)                                AS avg_pct_chg,
                SUM(CASE WHEN pct_chg > 0 THEN 1 ELSE 0 END) AS up_count,
                SUM(CASE WHEN pct_chg < 0 THEN 1 ELSE 0 END) AS down_count,
                SUM(amount) / 1e8                           AS total_amount_yi
            FROM ads.ads_stock_factor_wide
            WHERE trade_date = '{trade_date}'
            GROUP BY sw_industry_level1
            ORDER BY avg_pct_chg DESC
        """, self.engine)
        
        return {
            'top_stocks': df_top,
            'industry': df_industry,
            'trade_date': trade_date
        }
    
    def generate_markdown_report(self, data: dict) -> str:
        """
        生成 Markdown 格式文字报告
        
        Args:
            data: 数据字典
        
        Returns:
            Markdown 内容
        """
        trade_date = data['trade_date']
        df_top = data['top_stocks']
        df_industry = data['industry']
        
        lines = [
            f"# A股每日选股报告 {trade_date}",
            f"\n> 生成时间：{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}",
            "\n---\n",
            "## 一、市场概览\n",
        ]
        
        if not df_industry.empty:
            today_up = int(df_industry['up_count'].sum())
            today_dn = int(df_industry['down_count'].sum())
            today_amount = df_industry['total_amount_yi'].sum()
            
            lines.append(
                f"- 全市场涨跌比：**{today_up}** 家上涨 / "
                f"**{today_dn}** 家下跌"
            )
            lines.append(f"- 全市场成交额：**{today_amount:.0f}** 亿元")
            
            best_ind = df_industry.loc[df_industry['avg_pct_chg'].idxmax()]
            worst_ind = df_industry.loc[df_industry['avg_pct_chg'].idxmin()]
            
            lines.append(
                f"- 最强行业：**{best_ind['sw_industry_level1']}** "
                f"（平均涨幅 {best_ind['avg_pct_chg']:+.2f}%）"
            )
            lines.append(
                f"- 最弱行业：**{worst_ind['sw_industry_level1']}** "
                f"（平均涨幅 {worst_ind['avg_pct_chg']:+.2f}%）"
            )
        
        # 行业涨跌排名
        lines.append("\n## 二、行业涨跌排名\n")
        lines.append("| 行业 | 平均涨跌幅 | 上涨家数 | 下跌家数 | 成交额（亿）|")
        lines.append("|------|-----------|---------|---------|------------|")
        
        for _, row in df_industry.sort_values('avg_pct_chg', ascending=False).iterrows():
            arrow = "▲" if row['avg_pct_chg'] >= 0 else "▼"
            lines.append(
                f"| {row['sw_industry_level1']} "
                f"| {arrow} {row['avg_pct_chg']:+.2f}% "
                f"| {int(row['up_count'])} "
                f"| {int(row['down_count'])} "
                f"| {row['total_amount_yi']:.1f} |"
            )
        
        # 模型推荐股票
        lines.append("\n## 三、模型 Top20 推荐股票\n")
        
        if not df_top.empty:
            lines.append(
                "| 排名 | 代码 | 名称 | 行业 | 预测概率 | "
                "PE | PB | ROE | 市值分层 | 机构持仓 |"
            )
            lines.append(
                "|-----|------|------|------|---------|"
                "----|-----|-----|---------|---------|"
            )
            
            for rank, (_, row) in enumerate(df_top.head(20).iterrows(), start=1):
                lines.append(
                    f"| {rank} "
                    f"| {row['code']} "
                    f"| {row['stock_name']} "
                    f"| {row['sw_industry_level1']} "
                    f"| **{row['pred_prob']:.3f}** "
                    f"| {row['pe_ttm']:.1f} "
                    f"| {row['pb']:.2f} "
                    f"| {row['roe']:.1f}% "
                    f"| {row['market_cap_level']} "
                    f"| {row['fund_hold_ratio']*100:.2f}% |"
                )
        
        lines.append("\n## 四、选股策略说明\n")
        lines.append(
            "- **模型**：Gradient Boosting 分类器，"
            "TimeSeriesSplit 5折交叉验证"
        )
        lines.append(
            "- **目标**：预测未来5个交易日收盘价涨幅超过3%的概率"
        )
        lines.append(
            "- **特征**：技术指标因子 + 财务因子 + 基金持仓因子，"
            "行业中性化处理"
        )
        lines.append(
            "\n> **免责声明**：本报告由量化模型自动生成，"
            "仅供技术学习与研究，不构成任何投资建议。"
        )
        
        md_content = "\n".join(lines)
        
        # 保存文件
        output_path = self.report_dir / f'daily_report_{trade_date}.md'
        with open(output_path, 'w', encoding='utf-8') as f:
            f.write(md_content)
        
        logger.info(f"[Report] Markdown 已保存: {output_path}")
        return md_content
    
    def run(self, trade_date: str) -> Tuple[str, str]:
        """
        一键生成完整日报
        
        Args:
            trade_date: 交易日期
        
        Returns:
            (报告路径, Markdown 内容)
        """
        logger.info(f"[Report] 开始生成 {trade_date} 日报...")
        
        data = self.load_today_data(trade_date)
        md_text = self.generate_markdown_report(data)
        
        output_path = str(self.report_dir / f'daily_report_{trade_date}.md')
        logger.info(f"[Report] 日报生成完毕: {output_path}")
        
        return output_path, md_text