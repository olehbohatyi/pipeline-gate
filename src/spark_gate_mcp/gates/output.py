"""G3 to G6: compare a finished output with the contract a human wrote.

A container without agent code measures the output; this module decides what the facts mean.
Whatever could not be measured does not pass.
"""

from __future__ import annotations

from collections.abc import Callable
from decimal import Decimal

from pydantic import BaseModel

from spark_gate_mcp.catalog import Contract, ContractColumn, Reconciliation
from spark_gate_mcp.catalog.sample import safe_text
from spark_gate_mcp.sandbox import OutputFacts
from spark_gate_mcp.sandbox.explain import explain_error

type Mask = Callable[[str], str]


class OutputIssue(BaseModel):
    message: str
    hint: str


def judge_output(
    contract: Contract, facts: OutputFacts, mask: Mask
) -> dict[str, list[OutputIssue]]:
    """Return the issues of each gate; a gate without issues passed."""
    issues = {
        "G3": _schema(contract, facts, mask),
        "G4": _quality(contract, facts),
        "G5": _reconciliation(contract, facts),
        "G6": _policy(contract, facts, mask),
    }
    for gate, error in facts.errors.items():
        why = explain_error(error, mask=mask)
        issues[gate] = [OutputIssue(message=f"Not checked. {why.message}", hint=why.hint)]
    return issues


def _schema(contract: Contract, facts: OutputFacts, mask: Mask) -> list[OutputIssue]:
    issues = []
    for column in contract.columns:
        actual = facts.types.get(column.name)
        if actual is None:
            issues.append(
                OutputIssue(
                    message=f"Column {column.name} ({column.type}) is missing.",
                    hint="Select every column of the contract, spelled as in the contract.",
                )
            )
        elif actual != column.type:
            issues.append(
                OutputIssue(
                    message=f"Column {column.name} is {safe_text(mask(actual))}, "
                    f"the contract says {column.type}.",
                    hint=f'Cast it as the last step: .cast("{column.type}"). '
                    "Compute money in decimal, never in double.",
                )
            )
    if facts.unexpected_count:
        # The agent picks these names, and after a pivot they are data.
        names = ", ".join(safe_text(mask(n)) for n in facts.unexpected)
        more = facts.unexpected_count - len(facts.unexpected)
        issues.append(
            OutputIssue(
                message=f"Columns that the contract does not have: {names}"
                + (f" and {more} more." if more else "."),
                hint="End with a select of the contract's columns only.",
            )
        )
    return issues


def _quality(contract: Contract, facts: OutputFacts) -> list[OutputIssue]:
    issues = []
    for column in contract.columns:
        found = facts.columns.get(column.name)
        if found is None:
            if _has_rules(column):
                issues.append(_not_checked(column.name))
            continue
        name = column.name
        if found.nulls and not column.nullable:
            issues.append(
                OutputIssue(
                    message=f"Column {name} has {found.nulls} nulls, the contract allows none.",
                    hint="Look for an outer join without a match, or a failed try_cast.",
                )
            )
        if found.repeated and column.unique:
            issues.append(
                OutputIssue(
                    message=f"Column {name} must be unique, but {found.repeated} rows repeat "
                    "a value.",
                    hint="Aggregate to one row per value, and check that joins do not add rows.",
                )
            )
        if found.out_of_range:
            limits = [
                f"{label} {bound:g}"
                for label, bound in (("min", column.min), ("max", column.max))
                if bound is not None
            ]
            issues.append(
                OutputIssue(
                    message=f"Column {name} has {found.out_of_range} values outside the "
                    f"contract's range ({', '.join(limits)}).",
                    hint="Check the calculation. Do not clip or drop the rows.",
                )
            )
        if found.orphans:
            issues.append(
                OutputIssue(
                    message=f"Column {name} has {found.orphans} values that "
                    f"{column.references} does not have.",
                    hint=f"Take {name} from {column.references} without changing it.",
                )
            )
    return issues


def _has_rules(column: ContractColumn) -> bool:
    bounded = column.min is not None or column.max is not None
    return bool(not column.nullable or column.unique or bounded or column.references)


def _reconciliation(contract: Contract, facts: OutputFacts) -> list[OutputIssue]:
    issues = []
    totals = [*facts.totals, *[None] * len(contract.reconciliation)]
    for rule, pair in zip(contract.reconciliation, totals, strict=False):
        if pair is None:
            issues.append(_not_checked(rule.output))
        elif issue := _compare(rule, *pair):
            issues.append(issue)
    return issues


def _compare(rule: Reconciliation, output: str | None, source: str | None) -> OutputIssue | None:
    # The sum of no rows is null.
    actual, expected = Decimal(output or 0), Decimal(source or 0)
    if actual.is_finite() and expected.is_finite():
        difference = actual - expected
        if abs(difference) <= Decimal(str(rule.tolerance)):
            return None
        off = f"The difference is {difference:+f}, the contract allows {rule.tolerance:g}."
        less = difference < 0
        hint = (
            "Rows were lost: look for an inner join or a filter."
            if less
            else "Rows were counted twice: look for a join on a key that is not unique."
        )
    else:
        off, hint = "They cannot be compared.", "Look for a division by zero or NaN."
    return OutputIssue(
        message=f"{rule.output} is {actual:f}, but {rule.source} is {expected:f}. {off}", hint=hint
    )


def _policy(contract: Contract, facts: OutputFacts, mask: Mask) -> list[OutputIssue]:
    issues = [
        OutputIssue(
            message=f"Column {name} is forbidden by the contract.",
            hint="Remove it from the output.",
        )
        for name in facts.forbidden
    ]
    sources: dict[str, set[str]] = {}
    for column, source in facts.pii:
        sources.setdefault(column, set()).add(source)
    for column, found in sources.items():
        issues.append(
            OutputIssue(
                message=f"Column {safe_text(mask(column))} contains values of "
                f"{', '.join(sorted(found))}.",
                hint="Personal data must not reach the output, not even inside another text.",
            )
        )
    return issues


def _not_checked(what: str) -> OutputIssue:
    return OutputIssue(
        message=f"{what} was not checked: the column is missing or has the wrong type.",
        hint="Fix what G3 reports first.",
    )
