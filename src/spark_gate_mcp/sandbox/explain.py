"""Turn a failed sandbox run into one short message and a hint.

Spark and Python quote values in their errors: CAST_INVALID_INPUT shows the cell that did not
fit. So with real inputs the text is shown only for errors that come from the code itself,
such as an unknown column. For the rest the agent gets the kind of error and the line.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import NamedTuple

from spark_gate_mcp.catalog.sample import safe_text
from spark_gate_mcp.sandbox.runner import CodeError, Limits, SandboxResult, SandboxStatus

MAX_MESSAGE_CHARS = 400

# Raised while Spark plans a query, or by Python about names and types: before any row is read.
_CODE_ERRORS = frozenset(
    ("AnalysisException", "ParseException", "PySparkAttributeError", "PySparkTypeError")
    + ("AttributeError", "ImportError", "KeyError", "ModuleNotFoundError", "NameError")
    + ("SyntaxError", "TypeError", "UnboundLocalError")
)

_NAMES_HINT = "Check the names with describe_dataset and get_contract."
_DATA_HINT = "The data does not match the catalog. Ask the user to fix the data file."
# Spark error condition, or its beginning -> what to do about it.
_CONDITION_HINTS = {
    "UNRESOLVED_COLUMN": _NAMES_HINT,
    "UNRESOLVED_FIELD": _NAMES_HINT,
    "FIELD_NOT_FOUND": _NAMES_HINT,
    "ATTRIBUTE_NOT_SUPPORTED": f"DataFrame has no such method or column. {_NAMES_HINT}",
    "AMBIGUOUS_REFERENCE": 'Join with on="column", or rename the column on one side first.',
    "COLUMN_ALREADY_EXISTS": "Output column names must be unique. Select or rename after the join.",
    "MISSING_AGGREGATION": "Add the column to groupBy, or aggregate it.",
    "DATATYPE_MISMATCH": "Cast the argument to the type the function expects.",
    "NOT_COLUMN": "Pass a column name or a Column. For a constant use F.lit.",
    "UNRESOLVED_ROUTINE": "Spark has no such SQL function. Check its name.",
    "PARSE_SYNTAX_ERROR": "Fix the SQL text, or use functions from pyspark.sql.functions.",
    "CAST_INVALID_INPUT": "Some values do not fit the type. Use Column.try_cast.",
    "CANNOT_PARSE_TIMESTAMP": "Some values do not fit the format. Use F.try_to_timestamp.",
    "DIVIDE_BY_ZERO": "Use F.try_divide, or filter out zero divisors.",
    "NUMERIC_VALUE_OUT_OF_RANGE": "Use a wider decimal type, or check for duplicated rows.",
    "CAST_OVERFLOW": "Use a wider type for the result.",
    "ARITHMETIC_OVERFLOW": "Cast to a wider type before the calculation.",
    "MALFORMED_RECORD_IN_PARSING": _DATA_HINT,
    "FAILED_READ_FILE": _DATA_HINT,
}
_TYPE_HINTS = {
    "AssertionError": "Fix the pipeline, or the test if its expectation is wrong.",
    "KeyError": "There is no such key. The keys of inputs are the contract's inputs.",
    "NameError": "Define or import the name.",
}
_LINE_HINT = "Fix the line named in the message."
_WITHHELD_HINT = "Reproduce it in a test with a small DataFrame: run_tests shows the full text."

_SQLSTATE = re.compile(r"\s*SQLSTATE: \w{5}.*", re.DOTALL)
_ANSI_ADVICE = re.compile(r"\s*If necessary set .*", re.DOTALL)  # the agent cannot set options


type Mask = Callable[[str], str]


class Explanation(NamedTuple):
    message: str
    hint: str


def explain(result: SandboxResult, limits: Limits, *, mask: Mask | None) -> Explanation:
    """Explain a run that did not succeed.

    ``mask`` hides PII in the text. It is None only if the run had no real inputs, and then
    every error is shown in full.
    """
    match result.status:
        case SandboxStatus.TIMEOUT:
            return Explanation(
                f"The run was stopped after {limits.timeout_s:g} s.",
                "Look for a join without a key, a Python UDF or a loop over rows.",
            )
        case SandboxStatus.OUT_OF_MEMORY:
            return Explanation(
                f"The run needed more than {limits.memory_mb} MB of memory.",
                "Do not collect rows into Python. Let Spark aggregate them.",
            )
    if result.error is None:
        return Explanation(
            "The code ended the run without a result.",
            "Do not exit the process or start others; just return a DataFrame.",
        )
    return explain_error(result.error, mask=mask)


def explain_error(error: CodeError, *, mask: Mask | None) -> Explanation:
    kind = safe_text(error.condition or error.type)
    where = f" ({error.file} line {error.line})" if error.file and error.line else ""
    show = mask is None or error.type in _CODE_ERRORS
    text = _first_sentence(error) if show else "The text is withheld: it may quote input data."
    message = f"{kind}{where}: {text}" if text else f"{kind}{where}"
    if mask:  # before cutting: a cut value would no longer match
        message = mask(message)
    return Explanation(safe_text(message, MAX_MESSAGE_CHARS), _hint(error, shown=show))


def _first_sentence(error: CodeError) -> str:
    """Spark appends the SQL state, the query plan and a stack trace. Drop them."""
    text = error.text
    if error.condition:
        text = text.strip().removeprefix(f"[{error.condition}]")
        text = _ANSI_ADVICE.sub("", _SQLSTATE.sub("", text))
    return " ".join(text.split())


def _hint(error: CodeError, *, shown: bool) -> str:
    for condition, hint in _CONDITION_HINTS.items():
        if error.condition and error.condition.startswith(condition):
            return hint
    if hint := _TYPE_HINTS.get(error.type):
        return hint
    if not shown:
        return _WITHHELD_HINT
    return _LINE_HINT if error.line else "Fix what the message describes."
