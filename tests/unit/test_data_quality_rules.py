"""Unit tests for DQDL ruleset parsing (no AWS resources required)."""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock, patch

import pytest

import awswrangler as wr
import awswrangler.pandas as pd
from awswrangler.data_quality._create import _create_dqdl
from awswrangler.data_quality._utils import _rules_to_df, _split_dqdl_rules


def test_rules_to_df_plain() -> None:
    rules = 'Rules = [RowCount > 0, IsComplete "id", Uniqueness "id" > 0.95]'
    df = _rules_to_df(rules)
    assert df["rule_type"].tolist() == ["RowCount", "IsComplete", "Uniqueness"]
    assert df["parameter"].tolist()[1] == '"id"'


def test_rules_to_df_with_comments_and_newlines() -> None:
    """Glue DQ recommendations now emit multi-line rulesets with # comment lines."""
    rules = """Rules = [
        # Primary identifiers
        IsComplete "order_id",
        Uniqueness "order_id" > 0.95,  # inline comment
        # Value checks
        ColumnValues "kind" in ["a", "b,c"],
        RowCount > 0
    ]"""
    df = _rules_to_df(rules)
    assert len(df) == 4
    assert df["rule_type"].tolist() == ["IsComplete", "Uniqueness", "ColumnValues", "RowCount"]


def test_split_dqdl_handles_commas_inside_brackets_and_quotes() -> None:
    rules = _split_dqdl_rules('ColumnValues "k" in ["x,y", "z"], IsComplete "a, b", RowCount > 0')
    assert rules == ['ColumnValues "k" in ["x,y", "z"]', 'IsComplete "a, b"', "RowCount > 0"]


def test_split_dqdl_handles_composite_rules() -> None:
    rules = _split_dqdl_rules('(RowCount > 0) and (IsComplete "c0"), Uniqueness "c1" > 0.5')
    assert rules == ['(RowCount > 0) and (IsComplete "c0")', 'Uniqueness "c1" > 0.5']


def test_split_dqdl_hash_inside_string_is_not_a_comment() -> None:
    rules = _split_dqdl_rules('ColumnValues "code" in ["#1", "#2"], RowCount > 0')
    assert rules == ['ColumnValues "code" in ["#1", "#2"]', "RowCount > 0"]


def test_split_dqdl_trailing_comment_without_newline() -> None:
    assert _split_dqdl_rules("RowCount > 0 # trailing comment") == ["RowCount > 0"]


def test_split_dqdl_unbalanced_bracket_fails_safe() -> None:
    # A stray closing bracket must not disable the top-level comma split.
    assert _split_dqdl_rules('IsComplete "a"], RowCount > 0') == ['IsComplete "a"]', "RowCount > 0"]


@pytest.mark.parametrize(
    "rule, parameter, expression",
    [
        ('IsComplete "a"', '"a"', None),
        ('ColumnValues "a" = 5', '"a"', "= 5"),
        ('ColumnValues "a" != 5', '"a"', "!= 5"),
        ('ColumnValues "a" between 1 and 5', '"a"', "between 1 and 5"),
        ('ColumnValues "a" not between 1 and 5', '"a"', "not between 1 and 5"),
        ('ColumnValues "a" in ["x", "y"]', '"a"', 'in ["x", "y"]'),
        ('ColumnValues "a" not in ["x", "y"]', '"a"', 'not in ["x", "y"]'),
        ('ColumnValues "a" matches "[a-z]*"', '"a"', 'matches "[a-z]*"'),
        ('ColumnValues "a" not matches "[a-z]*"', '"a"', 'not matches "[a-z]*"'),
        ('ColumnValues "a" != NULL with threshold > 0.5', '"a"', "!= NULL with threshold > 0.5"),
        ('Completeness "a" > 0.5 where "b != 10"', '"a"', '> 0.5 where "b != 10"'),
        ('IsComplete "a" where "b = 10"', '"a" where "b = 10"', None),
        ('ColumnCorrelation "a" and "b" > 0.8', '"a" and "b"', "> 0.8"),
        ('DatasetMatch "reference" "id1,id2" >= 0.9', '"reference" "id1,id2"', ">= 0.9"),
        (
            'CustomSql "select count(*) from primary where a = 1" between 10 and 20',
            '"select count(*) from primary where a = 1"',
            "between 10 and 20",
        ),
        (r'CustomSql "select \"a\" from primary where b != 1" > 5', r'"select \"a\" from primary where b != 1"', "> 5"),
    ],
)
def test_rules_to_df_splits_parameter_and_expression(rule: str, parameter: str, expression: str | None) -> None:
    df = _rules_to_df(f"Rules = [ {rule} ]")

    assert df["parameter"].tolist() == [parameter]
    assert df["expression"].tolist() == [expression]
    assert _split_dqdl_rules(_create_dqdl(df)[len("Rules = [") : -1]) == [rule]


def test_composite_rule_is_unchanged_by_a_round_trip() -> None:
    rule = '(IsComplete "a") and (RowCount > 0)'

    assert _split_dqdl_rules(_create_dqdl(_rules_to_df(f"Rules = [ {rule} ]"))[len("Rules = [") : -1]) == [rule]


def _upsert(existing_rules: list[str], **kwargs: Any) -> list[str]:
    client = MagicMock()
    client.get_data_quality_ruleset.return_value = {"Ruleset": f"Rules = [ {', '.join(existing_rules)} ]"}
    with patch("awswrangler._utils.client", return_value=client):
        wr.data_quality.update_ruleset(name="ruleset", mode="upsert", **kwargs)
    ruleset: str = client.update_data_quality_ruleset.call_args.kwargs["Ruleset"]
    return _split_dqdl_rules(ruleset[len("Rules = [") : -1])


def test_upsert_replaces_negated_rule() -> None:
    existing = ["RowCount > 0", 'ColumnValues "a" not in ["x"]', 'ColumnValues "a" matches "[a-z]+"']
    df_rules = pd.DataFrame({"rule_type": ["ColumnValues"], "parameter": ['"a"'], "expression": ['not in ["y"]']})

    expected = ["RowCount > 0", 'ColumnValues "a" matches "[a-z]+"', 'ColumnValues "a" not in ["y"]']
    assert _upsert(existing, df_rules=df_rules) == expected
    assert _upsert(existing, dqdl_rules='Rules = [ ColumnValues "a" not in ["y"] ]') == expected


def test_upsert_keeps_custom_sql_rule_with_another_query() -> None:
    first, second = (f'CustomSql "select count(*) from primary where a = {value}" > 5' for value in (1, 2))

    assert _upsert([first], dqdl_rules=f"Rules = [ {second} ]") == [first, second]
