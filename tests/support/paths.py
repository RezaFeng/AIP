# -*- coding: utf-8 -*-
"""测试仓库路径单一真相源，消除各测试文件对目录层级的硬编码依赖。"""

from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
TESTS_ROOT = REPO_ROOT / "tests"
FIXTURES_DIR = TESTS_ROOT / "fixtures"
