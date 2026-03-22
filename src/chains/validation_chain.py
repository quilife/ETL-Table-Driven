from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any

from src.infrastructure.models import DataQualityResult, ValidationRuleConfig

logger = logging.getLogger(__name__)


@dataclass
class ValidationResult:
    passed: bool
    dq_results: list[DataQualityResult] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)


class ValidationError(Exception):
    """Raised when a rule with severity='error' fails."""

    def __init__(self, rule: ValidationRuleConfig, rows_failed: int, samples: list) -> None:
        self.rule = rule
        self.rows_failed = rows_failed
        self.samples = samples
        super().__init__(
            f"Validation rule '{rule.rule_name}' (id={rule.validation_id}) failed — "
            f"{rows_failed} rows violated condition: {rule.condition}"
        )


class ValidationChain:
    """
    Runs each rule in sequence. Error rules halt; warn rules log and continue.
    Works on any dict-of-lists (column → list of values) interface
    so it stays engine-agnostic. The executor converts its native frame
    before passing it in.
    """

    def __init__(self, rules: list[ValidationRuleConfig], run_id: int = 0) -> None:
        self._rules = rules
        self._run_id = run_id

    def run(
        self, data: dict[str, list[Any]], pipeline_id: int
    ) -> ValidationResult:
        """
        data: {column_name: [values...]}
        Returns a ValidationResult; raises ValidationError if a severity=error rule fails.
        """
        result = ValidationResult(passed=True)

        for rule in self._rules:
            dq, failed = self._evaluate_rule(rule, data, pipeline_id)
            result.dq_results.append(dq)

            if failed > 0:
                if rule.severity == "error":
                    raise ValidationError(
                        rule, failed, dq.sample_failing_values)
                else:
                    msg = (
                        f"[WARN] Rule '{rule.rule_name}' — "
                        f"{failed}/{dq.rows_evaluated} rows failed: {rule.condition}"
                    )
                    logger.warning(msg)
                    result.warnings.append(msg)

        return result

    # ── internal ────────────────────────────────────────────────────────────

    def _evaluate_rule(
        self, rule: ValidationRuleConfig, data: dict[str, list[Any]], pipeline_id: int
    ) -> tuple[DataQualityResult, int]:
        col = rule.column_name
        if col and col not in data:
            logger.warning(
                f"Validation rule '{rule.rule_name}' references unknown column '{col}' — skipping."
            )
            return (
                DataQualityResult(
                    run_id=self._run_id,
                    pipeline_id=pipeline_id,
                    validation_id=rule.validation_id,
                    rule_name=rule.rule_name,
                    rows_evaluated=0,
                    rows_passed=0,
                    rows_failed=0,
                    pass_rate_pct=100.0,
                ),
                0,
            )

        values = data.get(col, []) if col else []
        rows_evaluated = len(values) if col else _count_rows(data)
        rows_failed = self._count_failures(rule, data, values)
        rows_passed = rows_evaluated - rows_failed
        pass_rate = (rows_passed / rows_evaluated *
                     100) if rows_evaluated else 100.0
        samples = self._sample_failures(rule, data, values)

        dq = DataQualityResult(
            run_id=self._run_id,
            pipeline_id=pipeline_id,
            validation_id=rule.validation_id,
            rule_name=rule.rule_name,
            rows_evaluated=rows_evaluated,
            rows_passed=rows_passed,
            rows_failed=rows_failed,
            pass_rate_pct=round(pass_rate, 4),
            sample_failing_values=samples[:10],
        )
        return dq, rows_failed

    def _count_failures(
        self, rule: ValidationRuleConfig, data: dict, values: list
    ) -> int:
        """
        Evaluate condition string against columnar data.
        Supports: >= <= > < != ==, IS NOT NULL, IN ('a','b'), NOT NULL checks.
        """
        col = rule.column_name
        cond = rule.condition.strip()

        if col:
            return sum(1 for v in values if not _eval_condition(v, cond, col, data))
        # Row-level condition (no single column binding) — skip for now
        return 0

    def _sample_failures(
        self, rule: ValidationRuleConfig, data: dict, values: list
    ) -> list:
        col = rule.column_name
        if not col:
            return []
        cond = rule.condition.strip()
        return [v for v in values if not _eval_condition(v, cond, col, data)][:10]


# ── condition evaluator (simple, no exec/eval) ──────────────────────────────

def _count_rows(data: dict[str, list]) -> int:
    cols = list(data.values())
    return len(cols[0]) if cols else 0


def _eval_condition(value: Any, condition: str, col: str, data: dict) -> bool:
    """
    Minimal condition evaluator — covers most ETL validation patterns.
    Safe: no exec/eval. Extend for more complex expressions.
    """
    c = condition.strip()

    # IS NOT NULL
    if "IS NOT NULL" in c.upper():
        return value is not None and value != ""

    # IS NULL
    if "IS NULL" in c.upper():
        return value is None or value == ""

    # IN ('a', 'b', ...)
    if " IN (" in c.upper():
        raw = c[c.index("(") + 1: c.rindex(")")]
        allowed = {v.strip().strip("'\"") for v in raw.split(",")}
        return str(value) in allowed if value is not None else False

    # NOT IN ('a', 'b', ...)
    if " NOT IN (" in c.upper():
        raw = c[c.index("(") + 1: c.rindex(")")]
        excluded = {v.strip().strip("'\"") for v in raw.split(",")}
        return str(value) not in excluded if value is not None else True

    # Comparison operators
    for op in (">=", "<=", "!=", ">", "<", "="):
        if op in c:
            parts = c.split(op, 1)
            if len(parts) == 2:
                try:
                    rhs = float(parts[1].strip().strip("'\""))
                    lhs = float(value) if value is not None else None
                    if lhs is None:
                        return False
                    return {
                        ">=": lhs >= rhs,
                        "<=": lhs <= rhs,
                        "!=": lhs != rhs,
                        ">": lhs > rhs,
                        "<": lhs < rhs,
                        "=": lhs == rhs,
                        "==": lhs == rhs,
                    }[op]
                except (ValueError, TypeError):
                    rhs_s = parts[1].strip().strip("'\"")
                    lhs_s = str(value) if value is not None else ""
                    return {
                        ">=": lhs_s >= rhs_s,
                        "<=": lhs_s <= rhs_s,
                        "!=": lhs_s != rhs_s,
                        ">": lhs_s > rhs_s,
                        "<": lhs_s < rhs_s,
                        "=": lhs_s == rhs_s,
                        "==": lhs_s == rhs_s,
                    }[op]

    # Unrecognised — treat as passing (log a warning)
    logger.debug(f"Condition not parsed, defaulting to pass: '{condition}'")
    return True
