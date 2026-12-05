# -*- coding: utf-8 -*-

"""多成员数值对账归一化与异常行显式报告回归测试。"""

import pytest

from app.services.workspace_coordination import (
    parse_workspace_reconciliation,
    reconcile_workspace_sources,
    workspace_reconciliation_records,
)


@pytest.mark.parametrize(
    ("left_row", "right_row", "expected_unit", "expected_period", "expected_diff"),
    [
        (
            "对账项 | 已收收入 | 2026年11月 | 人民币万元 | 已入账 | 1.248",
            '{"metric":"已收收入","period":"2026.11","unit":"RMB","scope":"已入账","value":"12,300 元","source":"财务台账"}',
            "CNY",
            "2026-11",
            "差额 180",
        ),
        (
            "对账项 | 回款金额 | 2026/3/5 | ¥ | 已入账 | ¥ 12,480.50",
            "对账项 | 回款金额 | 2026年3月5日 | 元 | 已入账 | 12480.50",
            "CNY",
            "2026-03-05",
            "差额 0",
        ),
        (
            "对账项 | 净退款 | 2026年第4季度 | 美元 | 已确认 | -$1,200.25",
            "对账项 | 净退款 | 2026 Q4 | USD | 已确认 | -1000",
            "USD",
            "2026-Q4",
            "差额 200.25",
        ),
        (
            "对账项 | 毛利率 | 2026上半年 | 百分比 | 合并口径 | 35.5%",
            '{"metric":"毛利率","period":"2026-H1","unit":"%","scope":"合并口径","value":"35.25","source":"审计底稿"}',
            "%",
            "2026-H1",
            "差额 0.25",
        ),
        (
            "对账项 | 补贴收入 | 2026年度 | 元 | 已批复 | 1.5万",
            "对账项 | 补贴收入 | 2026 | CNY | 已批复 | ￥12,000",
            "CNY",
            "2026",
            "差额 3000",
        ),
    ],
)
def test_reconciliation_normalizes_periods_currencies_units_and_numbers(
    left_row: str,
    right_row: str,
    expected_unit: str,
    expected_period: str,
    expected_diff: str,
):
    """格式稍有偏差的期间、币种、量级词与千分位数值能归一化对齐复算。"""
    sources = [
        {"name": "销售｜销售台账", "answer": left_row},
        {"name": "财务｜财务台账", "answer": right_row},
    ]
    records = workspace_reconciliation_records(sources)
    assert len(records) == 2
    assert {item["unit"] for item in records} == {expected_unit}
    assert {item["period"] for item in records} == {expected_period}
    lines = reconcile_workspace_sources(sources)
    joined = "\n".join(lines)
    assert expected_diff in joined
    assert "待核实" not in joined


@pytest.mark.parametrize(
    ("bad_answer", "expected_reason"),
    [
        ("对账项 | 已收收入 | 2026-11 | USD | 已入账 | ¥12,480", "冲突"),
        ("对账项 | 已收收入 | 2026-11 | 万元 | 已入账 | 1.248万元", "同时包含量级词"),
        ("对账项 | 已收收入 | 2026-11 | CNY | 已入账 | 约12480元", "数值格式不可解析"),
        ("对账项 | 已收收入 | 2026-11 | CNY | 已入账 | 12,48", "数值格式不可解析"),
        ("对账项 | 已收收入 | 2026-11 | CNY | 12480", "列数应为 6 列"),
        ('{"metric":"已收收入","period":"2026-11","value":broken}', "JSON 格式解析失败"),
        ('{"metric":"已收收入","unit":"CNY","value":"12480"}', "对账字段不完整或包含未定义键"),
    ],
)
def test_reconciliation_reports_unparseable_and_conflicting_rows(bad_answer: str, expected_reason: str):
    """无法解析或存在口径冲突的对账行不得静默丢弃，必须在汇总结果中显式提示待核实。"""
    sources = [{"name": "财务组", "answer": bad_answer}]
    valid, invalid = parse_workspace_reconciliation(sources)
    assert valid == []
    assert len(invalid) == 1
    assert expected_reason in invalid[0]["reason"]
    lines = reconcile_workspace_sources(sources)
    joined = "\n".join(lines)
    assert "### 对账复算" in joined
    assert "待核实" in joined
    assert expected_reason in joined
    assert "来源 [1]" in joined


def test_reconciliation_ignores_regular_markdown_tables_and_isolates_quoted_invalid_rows():
    """普通说明表格不误报异常，成员复述他方错误原值时按责任来源隔离。"""
    sources = [
        {
            "name": "验收｜销售台账",
            "answer": "\n".join(
                [
                    "| 说明项 | 备注 |",
                    "| --- | --- |",
                    "| 本月核对 | 数据已确认 |",
                    '{"metric":"已收收入","period":"2026-11","unit":"CNY","scope":"已入账","value":"12,480","source":"销售台账"}',
                    '{"metric":"已收收入","period":"2026-11","unit":"CNY","scope":"已入账","value":"待确认","source":"财务台账"}',
                ]
            ),
        },
        {
            "name": "验收｜财务台账",
            "answer": "2026年11月 已收收入（财务台账原值） | 已收收入 | 2026-11 | 元 | 已入账 | 12300",
        },
    ]
    valid, invalid = parse_workspace_reconciliation(sources)
    assert len(valid) == 2
    assert invalid == []
    joined = "\n".join(reconcile_workspace_sources(sources))
    assert "差额 180" in joined
    assert "待核实" not in joined
