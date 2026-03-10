# ============================================================
# A 股选股分类模型训练器
# 使用 TimeSeriesSplit 防止未来数据泄露
# ============================================================
import pandas as pd
import numpy as np
import joblib
import json
from pathlib import Path
from sklearn.ensemble import RandomForestClassifier, GradientBoostingClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.model_selection import TimeSeriesSplit
from sklearn.metrics import (
    classification_report, roc_auc_score,
    precision_score, f1_score, accuracy_score
)
from typing import Dict, Optional, Any
import logging

logger = logging.getLogger(__name__)


class AStockModelTrainer:
    """
    A 股选股分类模型训练器
    使用 TimeSeriesSplit 防止未来数据泄露
    """
    
    MODELS = {
        'logistic_regression': LogisticRegression(
            C=0.1, max_iter=1000, class_weight='balanced'
        ),
        'random_forest': RandomForestClassifier(
            n_estimators=200, max_depth=8,
            min_samples_leaf=50, class_weight='balanced',
            random_state=42, n_jobs=-1
        ),
        'gradient_boosting': GradientBoostingClassifier(
            n_estimators=200, max_depth=4,
            learning_rate=0.05, subsample=0.8,
            random_state=42
        ),
    }
    
    def __init__(self, n_splits: int = 5):
        """
        初始化训练器
        
        Args:
            n_splits: 时间序列交叉验证折数
        """
        self.n_splits = n_splits
        self.tscv = TimeSeriesSplit(n_splits=n_splits)
        self.best_model: Optional[Any] = None
        self.best_model_name: Optional[str] = None
        self.results: Dict[str, Dict] = {}
    
    def walk_forward_validation(
        self, 
        X: np.ndarray, 
        y: np.ndarray, 
        model_name: str, 
        model: Any
    ) -> Dict[str, float]:
        """
        时间序列滚动验证（Walk-Forward Validation）
        严格按时间顺序划分训练/测试集，防止未来信息泄露
        
        Args:
            X: 特征矩阵
            y: 标签
            model_name: 模型名称
            model: 模型实例
        
        Returns:
            评估指标字典
        """
        auc_scores, f1_scores, precision_scores, accuracy_scores = [], [], [], []
        
        for fold, (train_idx, test_idx) in enumerate(self.tscv.split(X)):
            X_train, X_test = X[train_idx], X[test_idx]
            y_train, y_test = y[train_idx], y[test_idx]
            
            # 克隆模型以避免状态污染
            from sklearn.base import clone
            fold_model = clone(model)
            
            fold_model.fit(X_train, y_train)
            y_pred = fold_model.predict(X_test)
            y_prob = fold_model.predict_proba(X_test)[:, 1] \
                if hasattr(fold_model, 'predict_proba') else y_pred
            
            auc = roc_auc_score(y_test, y_prob)
            f1 = f1_score(y_test, y_pred, zero_division=0)
            prec = precision_score(y_test, y_pred, zero_division=0)
            acc = accuracy_score(y_test, y_pred)
            
            auc_scores.append(auc)
            f1_scores.append(f1)
            precision_scores.append(prec)
            accuracy_scores.append(acc)
            
            logger.debug(
                f"  [{model_name}] Fold {fold+1}: "
                f"AUC={auc:.4f}, F1={f1:.4f}, Precision={prec:.4f}"
            )
        
        return {
            'auc_mean': np.mean(auc_scores),
            'auc_std': np.std(auc_scores),
            'f1_mean': np.mean(f1_scores),
            'precision_mean': np.mean(precision_scores),
            'accuracy_mean': np.mean(accuracy_scores),
        }
    
    def train_all(self, X: np.ndarray, y: np.ndarray) -> 'AStockModelTrainer':
        """
        训练所有候选模型并选出最优
        
        Args:
            X: 特征矩阵
            y: 标签
        
        Returns:
            self（支持链式调用）
        """
        logger.info("====== 开始模型训练 ======")
        
        for name, model in self.MODELS.items():
            logger.info(f"\n--- Training: {name} ---")
            metrics = self.walk_forward_validation(X, y, name, model)
            self.results[name] = metrics
            
            logger.info(
                f"  Summary -> AUC: {metrics['auc_mean']:.4f} "
                f"(±{metrics['auc_std']:.4f}), "
                f"F1: {metrics['f1_mean']:.4f}"
            )
        
        # 以 AUC 均值选最优模型
        self.best_model_name = max(
            self.results, key=lambda k: self.results[k]['auc_mean']
        )
        self.best_model = self.MODELS[self.best_model_name]
        self.best_model.fit(X, y)  # 用全量数据重新训练
        
        logger.info(
            f"\n[Best Model] {self.best_model_name} "
            f"AUC={self.results[self.best_model_name]['auc_mean']:.4f}"
        )
        
        return self
    
    def predict(self, X: np.ndarray) -> np.ndarray:
        """
        使用最优模型进行预测
        
        Args:
            X: 特征矩阵
        
        Returns:
            预测标签
        """
        if self.best_model is None:
            raise ValueError("模型尚未训练，请先调用 train_all()")
        return self.best_model.predict(X)
    
    def predict_proba(self, X: np.ndarray) -> np.ndarray:
        """
        使用最优模型预测概率
        
        Args:
            X: 特征矩阵
        
        Returns:
            预测概率
        """
        if self.best_model is None:
            raise ValueError("模型尚未训练，请先调用 train_all()")
        return self.best_model.predict_proba(X)[:, 1]
    
    def get_feature_importance(self, feature_names: list) -> pd.DataFrame:
        """
        输出特征重要性（支持 RF/GBDT）
        
        Args:
            feature_names: 特征名列表
        
        Returns:
            特征重要性 DataFrame
        """
        if self.best_model is None:
            raise ValueError("模型尚未训练")
        
        if hasattr(self.best_model, 'feature_importances_'):
            importance = self.best_model.feature_importances_
        elif hasattr(self.best_model, 'coef_'):
            importance = np.abs(self.best_model.coef_[0])
        else:
            raise ValueError("模型不支持特征重要性")
        
        return pd.DataFrame({
            'feature': feature_names,
            'importance': importance
        }).sort_values('importance', ascending=False).reset_index(drop=True)
    
    def save(self, model_dir: str = "models/") -> None:
        """
        持久化模型与评估结果
        
        Args:
            model_dir: 模型保存目录
        """
        Path(model_dir).mkdir(parents=True, exist_ok=True)
        
        # 保存模型
        joblib.dump(self.best_model, f"{model_dir}/best_model.pkl")
        
        # 保存评估结果
        with open(f"{model_dir}/metrics.json", "w", encoding='utf-8') as f:
            json.dump({
                'best_model': self.best_model_name,
                'results': self.results
            }, f, indent=2, ensure_ascii=False)
        
        logger.info(f"[Saved] Model -> {model_dir}/best_model.pkl")
        logger.info(f"[Saved] Metrics -> {model_dir}/metrics.json")
    
    @classmethod
    def load(cls, model_dir: str = "models/") -> 'AStockModelTrainer':
        """
        加载已保存的模型
        
        Args:
            model_dir: 模型目录
        
        Returns:
            训练器实例
        """
        trainer = cls()
        trainer.best_model = joblib.load(f"{model_dir}/best_model.pkl")
        
        with open(f"{model_dir}/metrics.json", "r", encoding='utf-8') as f:
            data = json.load(f)
            trainer.best_model_name = data['best_model']
            trainer.results = data['results']
        
        logger.info(f"[Loaded] Model from {model_dir}")
        return trainer
    
    def get_classification_report(
        self, 
        X: np.ndarray, 
        y: np.ndarray
    ) -> str:
        """
        获取分类报告
        
        Args:
            X: 特征矩阵
            y: 真实标签
        
        Returns:
            分类报告字符串
        """
        y_pred = self.predict(X)
        return classification_report(y, y_pred)