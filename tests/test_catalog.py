import csv
import importlib.util
import json
from decimal import Decimal
from pathlib import Path

import pytest

from spark_gate_mcp.catalog import (
    CATALOG_PATH,
    CONTRACTS_DIR,
    REPO_ROOT,
    Catalog,
    CatalogError,
    DataFormat,
    load_catalog,
    load_contract,
    load_contracts,
)

SHIPPED_CONTRACTS = {"customer_revenue", "order_totals", "monthly_revenue"}


@pytest.fixture(scope="module")
def catalog() -> Catalog:
    return load_catalog()


def _header(path: Path, fmt: DataFormat) -> list[str]:
    if fmt is DataFormat.CSV:
        with path.open(encoding="utf-8") as f:
            return next(csv.reader(f))
    with path.open(encoding="utf-8") as f:
        return list(json.loads(f.readline()))


# --- shipped files -------------------------------------------------------------------


def test_catalog_loads(catalog: Catalog) -> None:
    assert catalog.ids == ["customers", "sales_orders", "order_items"]
    assert catalog.get("customers").pii_columns == ["email", "phone"]


def test_catalog_entries_point_at_existing_files_with_matching_columns(catalog: Catalog) -> None:
    for ds in catalog.datasets:
        path = REPO_ROOT / ds.path
        assert path.is_file(), ds.path
        assert _header(path, ds.format) == [c.name for c in ds.columns], ds.id


def test_all_shipped_contracts_load_against_catalog(catalog: Catalog) -> None:
    contracts = load_contracts(catalog=catalog)
    assert set(contracts) == SHIPPED_CONTRACTS


def test_customer_revenue_contract_matches_prd(catalog: Catalog) -> None:
    c = load_contract(CONTRACTS_DIR / "customer_revenue.yaml", catalog)
    assert c.name == "customer_revenue"
    assert c.inputs == ["sales_orders", "order_items", "customers"]
    cid, rev = c.columns
    assert (cid.name, cid.type, cid.nullable, cid.unique) == ("customer_id", "string", False, True)
    assert (rev.name, rev.type, rev.nullable, rev.min) == ("revenue_eur", "decimal(18,2)", False, 0)
    (rec,) = c.reconciliation
    assert (rec.output, rec.source, rec.tolerance) == (
        "sum(revenue_eur)",
        "sum(order_items.net_value_eur)",
        0.01,
    )
    assert c.forbidden_columns == ["email", "phone"]


def test_forbidden_columns_cover_catalog_pii(catalog: Catalog) -> None:
    for contract in load_contracts(catalog=catalog).values():
        for name in contract.inputs:
            assert set(catalog.get(name).pii_columns) <= set(contract.forbidden_columns)


# --- synthetic data ------------------------------------------------------------------


def _load_generator():
    spec = importlib.util.spec_from_file_location(
        "generate_synthetic_data", REPO_ROOT / "scripts" / "generate_synthetic_data.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_generator_reproduces_committed_data(tmp_path: Path) -> None:
    for path in _load_generator().generate(tmp_path):
        committed = REPO_ROOT / "data" / "synthetic" / path.name
        assert path.read_bytes() == committed.read_bytes(), path.name


def test_data_is_synthetic_and_consistent(catalog: Catalog) -> None:
    root = REPO_ROOT / "data" / "synthetic"
    with (root / "customers.csv").open(encoding="utf-8") as f:
        customers = list(csv.DictReader(f))
    with (root / "sales_orders.csv").open(encoding="utf-8") as f:
        orders = list(csv.DictReader(f))
    with (root / "order_items.json").open(encoding="utf-8") as f:
        items = [json.loads(line) for line in f]

    assert all(c["email"].endswith("@example.com") for c in customers)
    assert all(c["phone"].startswith("+1-555-01") for c in customers)
    customer_ids = {c["customer_id"] for c in customers}
    order_ids = {o["order_id"] for o in orders}
    assert len(customer_ids) == len(customers) and len(order_ids) == len(orders)
    assert {o["customer_id"] for o in orders} < customer_ids  # some customers never order
    assert {i["order_id"] for i in items} == order_ids
    for item in items:
        net = Decimal(item["net_value_eur"])
        assert isinstance(item["net_value_eur"], str) and net.as_tuple().exponent == -2
        expected = Decimal(item["unit_price_eur"]) * item["quantity"]
        expected = (expected * (100 - item["discount_pct"]) / 100).quantize(Decimal("0.01"))
        assert net == expected


# --- invalid input -------------------------------------------------------------------

VALID_CONTRACT = """\
inputs: [sales_orders, order_items]
columns:
  - {name: order_id, type: string, nullable: false, unique: true}
  - {name: total_eur, type: "decimal(18,2)", nullable: false, min: 0}
reconciliation:
  - {output: "sum(total_eur)", source: "sum(order_items.net_value_eur)", tolerance: 0.01}
forbidden_columns: [email]
"""


def _write(tmp_path: Path, text: str, name: str = "bad_contract.yaml") -> Path:
    path = tmp_path / name
    path.write_text(text, encoding="utf-8")
    return path


def _error(path: Path, catalog: Catalog | None = None) -> CatalogError:
    with pytest.raises(CatalogError) as exc:
        load_contract(path, catalog)
    err = exc.value
    assert err.path == path
    assert str(path) in str(err)
    return err


def test_valid_contract_fixture_loads(tmp_path: Path, catalog: Catalog) -> None:
    assert load_contract(_write(tmp_path, VALID_CONTRACT), catalog).name == "bad_contract"


def test_malformed_yaml_reports_line_and_column(tmp_path: Path) -> None:
    path = _write(tmp_path, "inputs: [sales_orders\ncolumns:\n  - {name: x\n")
    err = _error(path)
    (issue,) = err.issues
    assert issue.field == ""
    assert "YAML syntax error at line" in issue.reason
    assert "column" in issue.reason


def test_bad_indentation_is_a_syntax_error(tmp_path: Path) -> None:
    path = _write(tmp_path, "inputs:\n  - a\n bad: 1\n")
    assert "YAML syntax error" in str(_error(path))


def test_duplicate_key_is_rejected(tmp_path: Path) -> None:
    path = _write(tmp_path, VALID_CONTRACT + "inputs: [customers]\n")
    err = _error(path)
    assert "duplicate key 'inputs'" in str(err)
    assert "line 8" in str(err)


@pytest.mark.parametrize(
    ("text", "reason"),
    [("", "file is empty"), ("- a\n- b\n", "top level must be a mapping, got list")],
)
def test_wrong_top_level(tmp_path: Path, text: str, reason: str) -> None:
    assert reason in str(_error(_write(tmp_path, text)))


def test_missing_file(tmp_path: Path) -> None:
    assert "cannot read file" in str(_error(tmp_path / "nope.yaml"))


@pytest.mark.parametrize(
    ("old", "new", "field", "reason"),
    [
        ('"decimal(18,2)"', "float", "columns[1].type", "unsupported type 'float'"),
        ('"decimal(18,2)"', '"decimal(40,2)"', "columns[1].type", "precision must be 1..38"),
        ("nullable: false, unique", "unique", "columns[0].nullable", "Field required"),
        ("nullable: false, min", "nulable: false, min", "columns[1].nulable", "unknown field"),
        ("min: 0", '"min": "zero"', "columns[1].min", "valid number"),
        ("unique: true", "unique: true, min: 1", "columns[0]", "min/max need a numeric type"),
        (
            "tolerance: 0.01",
            "tolerance: -1",
            "reconciliation[0].tolerance",
            "greater than or equal",
        ),
        ('"sum(total_eur)"', '"avg(total_eur)"', "reconciliation[0]", "must be sum(<column>)"),
        ("name: order_id", "name: OrderId", "columns[0].name", "must be snake_case"),
        ("inputs: [sales_orders, order_items]", "inputs: []", "inputs", "at least 1 item"),
        ("[email]", "[order_id]", "", "forbidden_columns are also output columns: order_id"),
        ('"sum(total_eur)"', '"sum(revenue)"', "", "'sum(revenue)': no such output column"),
        (
            "order_items.net",
            "customers.net",
            "",
            "'sum(customers.net_value_eur)': not one of inputs",
        ),
    ],
)
def test_schema_violation_names_field_and_reason(
    tmp_path: Path, old: str, new: str, field: str, reason: str
) -> None:
    assert old in VALID_CONTRACT
    err = _error(_write(tmp_path, VALID_CONTRACT.replace(old, new, 1)))
    assert any(i.field == field and reason in i.reason for i in err.issues), err.issues
    assert reason in str(err)


def test_name_in_yaml_is_rejected(tmp_path: Path) -> None:
    err = _error(_write(tmp_path, "name: other\n" + VALID_CONTRACT))
    assert err.issues[0].field == "name"


def test_all_violations_reported_together(tmp_path: Path) -> None:
    text = VALID_CONTRACT.replace('"decimal(18,2)"', "float").replace(
        "tolerance: 0.01", "tolerance: x"
    )
    fields = {i.field for i in _error(_write(tmp_path, text)).issues}
    assert {"columns[1].type", "reconciliation[0].tolerance"} <= fields


@pytest.mark.parametrize(
    ("old", "new", "field", "reason"),
    [
        (
            "[sales_orders, order_items]",
            "[invoices, order_items]",
            "inputs[0]",
            "unknown dataset 'invoices'",
        ),
        (
            "order_items.net_value_eur",
            "order_items.gross",
            "reconciliation[0].source",
            "no column 'gross'",
        ),
        (
            "unique: true}",
            "unique: true, references: sales_orders.id}",
            "columns[0].references",
            "no column 'id'",
        ),
    ],
)
def test_contract_checked_against_catalog(
    tmp_path: Path, catalog: Catalog, old: str, new: str, field: str, reason: str
) -> None:
    path = _write(tmp_path, VALID_CONTRACT.replace(old, new, 1))
    load_contract(path)  # valid on its own
    err = _error(path, catalog)
    assert any(i.field == field and reason in i.reason for i in err.issues), err.issues


VALID_CATALOG = """\
datasets:
  - id: things
    description: Things.
    format: csv
    path: data/synthetic/things.csv
    columns:
      - {name: thing_id, type: string, nullable: false}
"""


@pytest.mark.parametrize(
    ("text", "field", "reason"),
    [
        (
            VALID_CATALOG.replace("format: csv", "format: xml"),
            "datasets[0].format",
            "'csv' or 'json'",
        ),
        (VALID_CATALOG.replace("data/synthetic", "../secrets"), "datasets[0]", "inside data/"),
        (VALID_CATALOG.replace("things.csv", "things.json"), "datasets[0]", "must end in .csv"),
        (
            VALID_CATALOG.replace("    description: Things.\n", ""),
            "datasets[0].description",
            "Field required",
        ),
        (
            VALID_CATALOG + VALID_CATALOG.split("\n", 1)[1],
            "",
            "duplicate dataset ids: things",
        ),
        (
            VALID_CATALOG.replace("nullable: false", "nullable: false, pii: maybe"),
            "datasets[0].columns[0].pii",
            "valid boolean",
        ),
    ],
)
def test_invalid_catalog(tmp_path: Path, text: str, field: str, reason: str) -> None:
    path = _write(tmp_path, VALID_CATALOG, "ok.yaml")
    assert load_catalog(path).ids == ["things"]
    path = _write(tmp_path, text, "datasets.yaml")
    with pytest.raises(CatalogError) as exc:
        load_catalog(path)
    assert any(i.field == field and reason in i.reason for i in exc.value.issues), exc.value.issues


def test_default_paths_point_into_repo() -> None:
    assert CATALOG_PATH.is_file()
    assert CONTRACTS_DIR.is_dir()


# --- review fixes --------------------------------------------------------------------


def test_non_utf8_file(tmp_path: Path) -> None:
    path = tmp_path / "bad_contract.yaml"
    path.write_bytes(b"inputs: [\xe9]\n")
    (issue,) = _error(path).issues
    assert "file is not valid UTF-8" in issue.reason


@pytest.mark.parametrize("text", ["? [a, b]\n: 1\n", "{[x]: 1}\n"])
def test_unhashable_key_reports_position(tmp_path: Path, text: str) -> None:
    (issue,) = _error(_write(tmp_path, text)).issues
    assert "YAML syntax error at line 1" in issue.reason
    assert "found unhashable key" in issue.reason


def test_sum_over_non_numeric_output_column(tmp_path: Path) -> None:
    text = VALID_CONTRACT.replace('"sum(total_eur)"', '"sum(order_id)"')
    err = _error(_write(tmp_path, text))
    assert "sum needs a numeric column, order_id is string" in str(err)


def test_sum_over_non_numeric_source_column(tmp_path: Path, catalog: Catalog) -> None:
    path = _write(tmp_path, VALID_CONTRACT.replace("net_value_eur", "product_id"))
    load_contract(path)  # the source column is only known to the catalog
    (issue,) = _error(path, catalog).issues
    assert issue.field == "reconciliation[0].source"
    assert "order_items.product_id is string" in issue.reason


def test_contract_file_name_must_be_snake_case(tmp_path: Path) -> None:
    (issue,) = _error(_write(tmp_path, VALID_CONTRACT, "monthly-revenue.yaml")).issues
    assert issue.field == ""
    assert "file name must be snake_case" in issue.reason


def test_yml_contract_is_not_silently_skipped(tmp_path: Path) -> None:
    _write(tmp_path, VALID_CONTRACT, "good.yaml")
    assert set(load_contracts(tmp_path)) == {"good"}
    _write(tmp_path, VALID_CONTRACT, "other.yml")
    with pytest.raises(CatalogError, match=r"\.yaml extension"):
        load_contracts(tmp_path)
