"""抽样检查财报累计口径是否疑似误接单季表。"""

from __future__ import annotations

from collections import defaultdict
from datetime import date
from math import isfinite
from pathlib import Path
import re
from typing import Iterable

from .compiler import CompiledCatalog
from .errors import CatalogReferenceError


_NUMERIC_TYPES = {"decimal128", "float64", "float32", "int64", "int32"}
_REPORT_DATE_NAMES = ("statdate", "reportdate", "enddate")


def audit_cumulative_finance_semantics(
    catalog: CompiledCatalog,
    *,
    database: str | Path,
    source_profile: str = "source",
    environment: str = "prod",
    dataset_ids: Iterable[str] | None = None,
    sample_instruments: int = 100,
    lookback_years: int = 2,
) -> dict[str, object]:
    """只读检查当前来源的财报记录，返回样本统计和疑似口径告警。"""
    if sample_instruments < 1 or lookback_years < 1:
        raise ValueError("抽样证券数和回看年数必须至少为 1")
    requested = set(dataset_ids or ())
    missing = sorted(requested - catalog.datasets.keys())
    if missing:
        raise CatalogReferenceError(f"财报体检包含未知 dataset: {missing}")

    bindings = {}
    for binding in catalog.bindings.values():
        if binding["source_profile"] == source_profile and binding["environment"] == environment:
            dataset_id = binding["dataset_id"]
            previous = bindings.get(dataset_id)
            if previous is None or binding["binding_version"] > previous["binding_version"]:
                bindings[dataset_id] = binding

    import duckdb

    path = Path(database).resolve()
    checked, skipped, warnings = [], [], []
    with duckdb.connect(str(path), read_only=True, config={"threads": "2", "memory_limit": "1GB"}) as connection:
        for dataset_id in sorted(requested or catalog.datasets.keys()):
            fields = [catalog.require_field(field_id) for field_id in catalog.datasets[dataset_id]["fields"]]
            cumulative = [field for field in fields if field["data_type"] in _NUMERIC_TYPES
                          and field.get("finance_semantics", {}).get("value_semantics") == "cumulative"]
            if not cumulative:
                if requested:
                    skipped.append({"dataset_id": dataset_id, "status": "skipped_no_cumulative_fields"})
                continue
            if dataset_id not in bindings:
                skipped.append({"dataset_id": dataset_id, "status": "skipped_no_binding"})
                continue
            result = _audit_dataset(connection, fields, cumulative, bindings[dataset_id],
                                    sample_instruments, lookback_years)
            if result["status"].startswith("skipped_"):
                skipped.append(result)
                continue
            checked.append(result)
            warnings.extend(_warnings_for_dataset(result))
    return {
        "status": "warn" if warnings else "pass",
        "catalog_hash": catalog.catalog_hash,
        "database": str(path),
        "database_access": "read_only",
        "checked_datasets": checked,
        "skipped_datasets": skipped,
        "warnings": warnings,
    }


def _audit_dataset(connection, fields, cumulative, binding, sample_instruments, lookback_years):
    dataset_id, object_name = binding["dataset_id"], binding["object_name"]
    result = {"dataset_id": dataset_id, "binding_id": binding["binding_id"], "object_name": object_name}
    columns = {field_id: entry["column"] for field_id, entry in binding["column_bindings"].items()
               if entry.get("kind") == "direct"}
    direct = [(field, columns[field["field_id"]]) for field in fields if field["field_id"] in columns]
    temporal = [(field, column) for field, column in direct
                if field["data_type"] in {"date32", "date64"} or field["data_type"].startswith("timestamp")]
    report = _find_date_column(temporal, "report_period", _REPORT_DATE_NAMES)
    if report is None:
        return {**result, "status": "skipped_no_report_date"}
    code = next((column for field, column in direct if field["semantic_type"] == "identifier"
                 and field["data_type"] == "string"), None)
    if code is None:
        code = next((column for field, column in direct if field.get("finance_semantics", {}).get("value_semantics")
                     == "identifier" or field["semantic_type"] == "identifier"), None)
    if code is None:
        return {**result, "status": "skipped_no_instrument"}

    metrics = []
    for field in cumulative:
        field_id = field["field_id"]
        if field_id in columns:
            column = columns[field_id]
            revenue = any("revenue" in name.lower() for name in (field_id, field["logical_name"], column))
            metrics.append((field_id, column, revenue))
    metrics = ([metric for metric in metrics if metric[2]] or metrics)[:3]
    if not metrics:
        return {**result, "status": "skipped_no_direct_metrics"}
    publication = _find_date_column(temporal, "publication_date", ("pubdate", "publicationdate"))
    if publication is None:
        publication_names = {field["finance_semantics"].get("publication_date") for field in cumulative}
        publication = next((column for field, column in temporal
                            if column in publication_names or field["field_id"] in publication_names), None)

    table, code_col, report_col = map(_identifier, (object_name, code, report))
    metric_cols = [_identifier(column) for _, column, _ in metrics]
    publication_col = _identifier(publication) if publication is not None else None
    max_year, = connection.execute(f"SELECT year(max({report_col})) FROM {table}").fetchone()
    if max_year is None:
        return {**result, "status": "empty", "fields": []}

    first_date = date(max(1, max_year - lookback_years), 1, 1)
    projection = ", ".join(f"CAST(t.{column} AS DOUBLE)" for column in metric_cols)
    # 公告日期相同或未绑定公告列时，按数值列的固定顺序消除重复记录。
    revision_order = ([publication_col] if publication_col is not None else []) + metric_cols
    order = ", ".join(f"t.{column} DESC NULLS LAST" for column in revision_order)
    rows = connection.execute(f"""
        WITH sampled_codes AS (
            SELECT DISTINCT {code_col} AS code
            FROM {table}
            WHERE {report_col} >= ? AND {code_col} IS NOT NULL
            ORDER BY code
            LIMIT ?
        )
        SELECT t.{code_col}, CAST(t.{report_col} AS DATE), {projection}
        FROM {table} t JOIN sampled_codes s ON t.{code_col} = s.code
        WHERE t.{report_col} >= ?
        QUALIFY row_number() OVER (PARTITION BY t.{code_col}, CAST(t.{report_col} AS DATE)
                                  ORDER BY {order}) = 1
        ORDER BY 1, 2
        """, [first_date, sample_instruments, first_date]).fetchall()
    return {**result, "status": "checked", "first_report_year": first_date.year, "max_report_year": max_year,
            "fields": [_summarize_field(rows, index, *metric) for index, metric in enumerate(metrics, start=2)]}


def _find_date_column(fields, semantics, names):
    declared = next((column for field, column in fields
                     if field.get("finance_semantics", {}).get("value_semantics") == semantics), None)
    if declared is not None:
        return declared
    for name in names:
        for field, column in fields:
            if any(name in value.lower().replace("_", "") for value in (field["field_id"], column)):
                return column
    return None


def _identifier(value: str) -> str:
    if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value) is None:
        raise CatalogReferenceError(f"财报体检不支持 SQL 标识符 {value!r}")
    return f'"{value}"'


def _summarize_field(rows, index, field_id, physical_column, revenue):
    periods = defaultdict(dict)
    for row in rows:
        code, report_date, value = row[0], row[1], row[index]
        if value is not None and isfinite(value):
            periods[code, report_date.year][report_date.month, report_date.day] = value

    multi_quarter = comparable = lower = 0
    examples = []
    for (code, year), values in periods.items():
        q3, q4 = values.get((9, 30)), values.get((12, 31))
        has_pair = q3 is not None and q4 is not None
        multi_quarter += len(values) >= 3 or has_pair
        if not has_pair:
            continue
        if q3 == 0 or (revenue and (q3 < 0 or q4 <= 0)):
            continue
        comparable += 1
        if q4 < q3:
            lower += 1
            if len(examples) < 5:
                examples.append((code, year, q3, q4))

    ratio = lower / comparable if comparable else 0.0
    return {"field_id": field_id, "physical_column": physical_column, "is_revenue": revenue,
            "total_company_years": len(periods), "multi_quarter_company_years": multi_quarter,
            "comparable_pairs": comparable, "q4_less_than_q3_count": lower,
            "q4_less_than_q3_ratio": round(ratio, 4), "examples": examples}


def _warnings_for_dataset(dataset):
    for field in dataset["fields"]:
        comparable, lower = field["comparable_pairs"], field["q4_less_than_q3_count"]
        ratio_scale = 20 if field["is_revenue"] else 5
        if comparable >= 10 and ratio_scale * lower >= 3 * comparable:
            table = dataset["object_name"]
            yield {
                **{key: field[key] for key in ("field_id", "physical_column", "comparable_pairs",
                                              "q4_less_than_q3_count", "q4_less_than_q3_ratio", "examples")},
                "severity": "warning",
                "code": "possible_single_quarter_table_marked_cumulative",
                "dataset_id": dataset["dataset_id"],
                "object_name": table,
                "message": (f"表 {table} 声明为 cumulative（累计口径），但抽样 {comparable} 组公司年中 "
                            f"{lower / comparable:.1%} 出现 12-31 值小于 09-30 值，疑似误接单季度表，"
                            "请核对是否应使用年度累计表。"),
            }
