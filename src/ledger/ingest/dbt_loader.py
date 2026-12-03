"""dbt project & model config loader for lineage, scheduling, and PR patching."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

CONFIG_BLOCK_RE = re.compile(r"\{\{\s*config\s*\((.*?)\)\s*\}\}", re.DOTALL | re.IGNORECASE)
REF_RE = re.compile(r"\{\{\s*ref\s*\(\s*['\"]([a-zA-Z0-9_]+)['\"]\s*\)\s*\}\}")
SOURCE_RE = re.compile(r"\{\{\s*source\s*\(\s*['\"]([a-zA-Z0-9_]+)['\"]\s*,\s*['\"]([a-zA-Z0-9_]+)['\"]\s*\)\s*\}\}")


@dataclass
class DbtModelSpec:
    model_name: str
    schema_name: str
    canonical_name: str
    layer: str
    file_path: Path
    raw_sql: str
    resolved_sql: str
    materialization: str = "table"
    enabled: bool = True
    partition_by: list[str] = field(default_factory=list)
    cluster_by: list[str] = field(default_factory=list)
    schedule_cron: str | None = None
    daily_runs: float = 1.0
    tags: list[str] = field(default_factory=list)
    refs: list[str] = field(default_factory=list)
    sources: list[str] = field(default_factory=list)


def _infer_layer(model_name: str, rel_parts: tuple[str, ...]) -> str:
    joined = "/".join(rel_parts).lower()
    if "staging" in joined or model_name.startswith("stg_"):
        return "staging"
    if "intermediate" in joined or model_name.startswith("int_"):
        return "intermediate"
    if "mart" in joined or model_name.startswith(("fct_", "dim_", "mart_", "rpt_")):
        return "mart"
    return "model"


def _parse_config_kwargs(config_body: str) -> dict[str, Any]:
    """Extract common dbt config(...) keys safely without executing Jinja."""
    result: dict[str, Any] = {}
    mat_match = re.search(r"materialized\s*=\s*['\"]([a-zA-Z0-9_]+)['\"]", config_body)
    if mat_match:
        result["materialized"] = mat_match.group(1)

    en_match = re.search(r"enabled\s*=\s*(true|false|True|False)", config_body)
    if en_match:
        result["enabled"] = en_match.group(1).lower() == "true"

    part_match = re.search(
        r"partition_by\s*=\s*(?:\{\s*['\"]field['\"]\s*:\s*['\"]([a-zA-Z0-9_]+)['\"]|\[(.*?)\]|['\"]([a-zA-Z0-9_]+)['\"])",
        config_body,
        re.DOTALL,
    )
    if part_match:
        if part_match.group(1):
            result["partition_by"] = [part_match.group(1)]
        elif part_match.group(2) is not None:
            result["partition_by"] = re.findall(r"['\"]([a-zA-Z0-9_]+)['\"]", part_match.group(2))
        elif part_match.group(3):
            result["partition_by"] = [part_match.group(3)]

    clust_match = re.search(r"cluster_by\s*=\s*(?:\[(.*?)\]|['\"]([a-zA-Z0-9_]+)['\"])", config_body, re.DOTALL)
    if clust_match:
        if clust_match.group(1) is not None:
            result["cluster_by"] = re.findall(r"['\"]([a-zA-Z0-9_]+)['\"]", clust_match.group(1))
        elif clust_match.group(2):
            result["cluster_by"] = [clust_match.group(2)]

    tags_match = re.search(r"tags\s*=\s*\[(.*?)\]", config_body, re.DOTALL)
    if tags_match:
        result["tags"] = re.findall(r"['\"]([a-zA-Z0-9_\-:]+)['\"]", tags_match.group(1))

    return result


def _cron_to_daily_runs(schedule: str | None) -> float:
    if not schedule:
        return 1.0
    s = schedule.strip().lower()
    if s in ("hourly", "0 * * * *"):
        return 24.0
    if "*/6" in s or "every_6h" in s:
        return 4.0
    if "*/4" in s or "every_4h" in s:
        return 6.0
    if "*/15" in s:
        return 96.0
    if s in ("daily", "0 2 * * *"):
        return 1.0
    return 1.0


def load_dbt_project(project_dir: Path) -> dict[str, DbtModelSpec]:
    """Load dbt models, schema metadata, and schedules from a dbt project directory."""
    if not project_dir.exists():
        return {}

    project_yml = project_dir / "dbt_project.yml"
    default_schema = "analytics"
    if project_yml.exists():
        proj_cfg = yaml.safe_load(project_yml.read_text(encoding="utf-8")) or {}
        default_schema = proj_cfg.get("schema", "analytics")

    schedules_file = project_dir / "schedules.yml"
    schedule_map: dict[str, dict[str, Any]] = {}
    if schedules_file.exists():
        sched_cfg = yaml.safe_load(schedules_file.read_text(encoding="utf-8")) or {}
        schedule_map = sched_cfg.get("models", {}) or {}

    models_dir = project_dir / "models"
    if not models_dir.exists():
        return {}

    sql_files = sorted(models_dir.rglob("*.sql"))
    # First pass to know each model's schema
    model_schemas: dict[str, str] = {}
    for sql_file in sql_files:
        name = sql_file.stem
        rel_parts = sql_file.relative_to(models_dir).parts
        layer = _infer_layer(name, rel_parts)
        schema_name = "staging" if layer == "staging" else default_schema
        model_schemas[name] = schema_name

    specs: dict[str, DbtModelSpec] = {}
    for sql_file in sql_files:
        raw_sql = sql_file.read_text(encoding="utf-8")
        name = sql_file.stem
        rel_parts = sql_file.relative_to(models_dir).parts
        layer = _infer_layer(name, rel_parts)
        schema_name = model_schemas[name]
        canonical = f"{schema_name}.{name}"

        cfg: dict[str, Any] = {}
        cfg_match = CONFIG_BLOCK_RE.search(raw_sql)
        if cfg_match:
            cfg = _parse_config_kwargs(cfg_match.group(1))

        refs = REF_RE.findall(raw_sql)
        sources = [f"{src}.{tbl}" for src, tbl in SOURCE_RE.findall(raw_sql)]

        # Resolve Jinja {{ ref(...) }} and {{ source(...) }} into valid SQL for sqlglot AST parsing
        resolved = CONFIG_BLOCK_RE.sub("", raw_sql).strip()
        resolved = REF_RE.sub(lambda m: f"{model_schemas.get(m.group(1), default_schema)}.{m.group(1)}", resolved)
        resolved = SOURCE_RE.sub(lambda m: f"{m.group(1)}.{m.group(2)}", resolved)

        sched_info = schedule_map.get(name, {})
        cron = sched_info.get("cron")
        daily_runs = float(sched_info.get("daily_runs") or _cron_to_daily_runs(cron))

        specs[canonical] = DbtModelSpec(
            model_name=name,
            schema_name=schema_name,
            canonical_name=canonical,
            layer=layer,
            file_path=sql_file,
            raw_sql=raw_sql,
            resolved_sql=resolved,
            materialization=cfg.get("materialized", "table"),
            enabled=cfg.get("enabled", True),
            partition_by=cfg.get("partition_by", []),
            cluster_by=cfg.get("cluster_by", []),
            schedule_cron=cron,
            daily_runs=daily_runs,
            tags=cfg.get("tags", []),
            refs=refs,
            sources=sources,
        )
    return specs
