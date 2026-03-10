# ============================================================
# 统一日志工具
# ============================================================
import logging
import sys
from pathlib import Path
from datetime import datetime


def get_logger(name: str, log_dir: str = 'logs/') -> logging.Logger:
    """
    获取统一格式的 Logger
    同时输出到控制台和日志文件
    
    Args:
        name: Logger 名称
        log_dir: 日志目录
    
    Returns:
        配置好的 Logger
    """
    Path(log_dir).mkdir(parents=True, exist_ok=True)
    log_file = Path(log_dir) / f"{datetime.today().strftime('%Y%m%d')}.log"
    
    logger = logging.getLogger(name)
    
    if logger.handlers:
        return logger  # 防止重复添加 handler
    
    logger.setLevel(logging.INFO)
    
    formatter = logging.Formatter(
        fmt='%(asctime)s [%(levelname)s] %(name)s:%(lineno)d - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )
    
    # 控制台 handler
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(formatter)
    console_handler.setLevel(logging.INFO)
    
    # 文件 handler（自动按日期滚动）
    file_handler = logging.FileHandler(log_file, encoding='utf-8')
    file_handler.setFormatter(formatter)
    file_handler.setLevel(logging.DEBUG)
    
    logger.addHandler(console_handler)
    logger.addHandler(file_handler)
    
    return logger


class PipelineTimer:
    """
    流水线计时器：记录每个步骤的耗时
    用于性能监控和 SLA 报警
    """
    
    def __init__(self, pipeline_name: str):
        """
        初始化计时器
        
        Args:
            pipeline_name: 流水线名称
        """
        self.pipeline_name = pipeline_name
        self.logger = get_logger(f'timer.{pipeline_name}')
        self.steps: dict = {}
        self._start_time: float = 0.0
    
    def __enter__(self):
        import time
        self._start_time = time.time()
        self.logger.info(f"[{self.pipeline_name}] 开始执行")
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        import time
        total = time.time() - self._start_time
        self.logger.info(
            f"[{self.pipeline_name}] 执行完毕，总耗时 {total:.2f}s"
        )
        if self.steps:
            self.logger.info("各步骤耗时明细：")
            for step, cost in self.steps.items():
                self.logger.info(f"  {step:<30}: {cost:.2f}s")
        return False  # 不吞异常
    
    def record(self, step_name: str, elapsed: float):
        """
        记录步骤耗时
        
        Args:
            step_name: 步骤名称
            elapsed: 耗时（秒）
        """
        self.steps[step_name] = elapsed
        self.logger.info(f"  [{step_name}] 耗时 {elapsed:.2f}s")