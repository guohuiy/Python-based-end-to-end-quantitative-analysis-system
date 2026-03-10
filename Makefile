.PHONY: install lint test coverage run-ingest run-train run-full clean

# 安装依赖
install:
	pip install -r requirements.txt

# 代码格式化与检查
lint:
	black src/ tests/ dags/ --line-length 100
	ruff check src/ tests/ dags/
	pylint src/ --rcfile=.pylintrc
	mypy src/ --ignore-missing-imports

# 运行单元测试
test:
	pytest tests/ -v --tb=short

# 测试覆盖率报告
coverage:
	pytest tests/ --cov=src --cov-report=html --cov-report=term-missing
	@echo "Coverage report -> htmlcov/index.html"

# 单独运行各模式
run-ingest:
	python src/main.py --mode ingest --date $(date)

run-train:
	python src/main.py --mode train --date $(date)

run-predict:
	python src/main.py --mode predict --date $(date)

run-tableau:
	python src/main.py --mode tableau --date $(date)

run-full:
	python src/main.py --mode full --date $(date)

# 初始化数据库表结构
init-db:
	psql -U astock_user -d astock -f sql/init/create_tables.sql

# 清理临时文件
clean:
	find . -type f -name "*.pyc" -delete
	find . -type d -name "__pycache__" -delete
	find . -type d -name ".pytest_cache" -delete
	rm -rf htmlcov/ .coverage
	rm -rf data/ods/*/dt=temp/