from __future__ import annotations

import logging
from typing import Any

from src.infrastructure.models import TransformRuleConfig

logger = logging.getLogger(__name__)


class TransformationChain:
    """
    Applies transform rules in priority order.
    Rules with engine_filter set are only applied if current_engine matches.
    """

    def __init__(self, rules: list[TransformRuleConfig], current_engine: str) -> None:
        self._rules = sorted(rules, key=lambda r: r.priority)
        self._engine = current_engine

    def apply(self, data: dict[str, list[Any]]) -> dict[str, list[Any]]:
        """
        data: {column_name: [values...]}
        Returns data with new/overwritten target columns applied.
        """
        for rule in self._rules:
            if rule.engine_filter and rule.engine_filter != self._engine:
                logger.debug(
                    f"Skipping rule '{rule.target_column}' (engine_filter={rule.engine_filter}, "
                    f"current={self._engine})"
                )
                continue
            data = self._apply_rule(rule, data)
        return data

    def _apply_rule(
        self, rule: TransformRuleConfig, data: dict[str, list[Any]]
    ) -> dict[str, list[Any]]:
        """
        Evaluate a simple expression against columnar data.
        For complex expressions (e.g. SQL functions), defer to the executor.
        """
        expr = rule.expression.strip()
        row_count = _count_rows(data)

        try:
            result = _eval_expression(expr, data, row_count)
            data[rule.target_column] = result
            logger.debug(
                f"Applied transform '{rule.target_column}' = '{expr}'")
        except Exception as exc:
            logger.warning(
                f"Transform rule '{rule.target_column}' expression '{expr}' failed: {exc} — skipping."
            )
        return data


def _count_rows(data: dict[str, list]) -> int:
    cols = list(data.values())
    return len(cols[0]) if cols else 0


def _eval_expression(
    expr: str, data: dict[str, list[Any]], row_count: int
) -> list[Any]:
    """
    Minimal safe expression evaluator.
    Supports: col * col, col + col, col - col, col / col, col != col, col == col.
    Literals and multi-op expressions are stored as-is (executor handles them).
    """
    import operator as op_module

    OPS = {
        "*": op_module.mul,
        "/": op_module.truediv,
        "+": op_module.add,
        "-": op_module.sub,
        "!=": op_module.ne,
        "==": op_module.eq,
    }

    for symbol, fn in OPS.items():
        if symbol in expr:
            parts = expr.split(symbol, 1)
            lhs_ref = parts[0].strip()
            rhs_ref = parts[1].strip()
            if lhs_ref in data:
                lhs_vals = data[lhs_ref]
                if rhs_ref in data:
                    rhs_vals = data[rhs_ref]
                    return [
                        _safe_op(fn, l, r) for l, r in zip(lhs_vals, rhs_vals)
                    ]
                else:
                    # rhs is a literal
                    try:
                        rhs_lit = float(rhs_ref)
                        return [_safe_op(fn, l, rhs_lit) for l in lhs_vals]
                    except ValueError:
                        pass

    # Column reference passthrough
    if expr in data:
        return data[expr]

    # Literal or complex SQL expression — return as placeholder string
    return [expr] * row_count


def _safe_op(fn, lhs: Any, rhs: Any) -> Any:
    try:
        return fn(float(lhs), float(rhs))
    except (TypeError, ValueError, ZeroDivisionError):
        return None
