@echo off
chcp 65001 >nul
echo.
echo 🎯 Tableau 交互式可视化看板测试（PostgreSQL模式）
echo ==================================================
echo.
echo 请确保您已安装以下软件：
echo   - Python 3.11+
echo   - Tableau Desktop (或 Tableau Public)
echo   - psycopg2, pandas (Python包)
echo   - PostgreSQL 服务已启动
echo.
pause

echo.
echo 步骤1: 检查Python环境...
python --version >nul 2>&1
if %errorlevel% == 0 (
    echo ✅ Python 环境正常
) else (
    echo ❌ Python 未安装或未配置环境变量
    echo 请安装 Python 3.11+ 并添加到环境变量
    pause
    exit /b 1
)

echo.
echo 步骤2: 检查依赖包...
python -c "import psycopg2, pandas" >nul 2>&1
if %errorlevel% == 0 (
    echo ✅ 依赖包检查通过
) else (
    echo ⚠️ 缺少依赖包，正在安装...
    python -m pip install psycopg2-binary pandas
    if %errorlevel% == 0 (
        echo ✅ 依赖包安装成功
    ) else (
        echo ❌ 依赖包安装失败
        echo 请手动运行: pip install psycopg2-binary pandas
        pause
        exit /b 1
    )
)

echo.
echo 步骤3: 创建PostgreSQL示例数据...
cd /d "C:\Users\huiya\Desktop\astock-analytics"
python quick_tableau_test.py >nul 2>&1
if %errorlevel% == 0 (
    echo ✅ PostgreSQL示例数据创建成功
) else (
    echo ❌ PostgreSQL示例数据创建失败
    echo 请检查PostgreSQL服务是否启动，数据库'astock'是否存在
    echo 可以运行以下命令启动Docker服务:
    echo   docker-compose up -d postgres
    pause
    exit /b 1
)

echo.
echo 步骤4: Tableau 连接信息（PostgreSQL）
echo ==================================================
echo 数据库类型: PostgreSQL
echo 服务器: localhost
echo 端口: 5432
echo 数据库: astock
echo 用户名: astock_user
echo 密码: astock_pass
echo 数据源名称: AStock PostgreSQL 测试数据
echo ==================================================
echo.

echo 步骤5: 推荐的测试步骤
echo 1) 打开 Tableau Desktop
echo 2) 连接 -> 到服务器 -> PostgreSQL
echo 3) 输入连接信息（见上表）
echo 4) 选择数据表: ads.ads_stock_factor_wide
echo 5) 开始创建可视化看板
echo.

echo 步骤6: 可用的数据表
echo   - ads.ads_stock_factor_wide (因子宽表 - 推荐)
echo   - ads.ads_stock_prediction (预测结果)
echo   - dwd.dwd_stock_info (股票基本信息)
echo.

echo 🎉 准备完成！现在可以开始Tableau可视化测试了！
echo.
echo 📖 详细指南:
echo   - 查看: tableau_connection_guide_postgresql.md (PostgreSQL连接说明)
echo   - 查看: tableau_dashboard_instructions.md (看板创建)
echo   - 查看: tableau/calculated_fields.md (计算字段)
echo.

echo 💡 提示: 您现在可以:
echo   1. 打开 Tableau Desktop 进行连接测试
echo   2. 查看生成的文档了解详细操作
echo   3. 参考 TABLEAU_TEST_MANUAL.md 完整测试指南
echo.

echo 📁 数据库: PostgreSQL (astock数据库)
echo.

pause