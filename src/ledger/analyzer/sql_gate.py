"""CI / Pre-commit SQL anti-pattern gate (`costgraft check`)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from ledger.analyzer.ast_rules import analyze_query_ast
from ledger.ingest.dbt_loader import CONFIG_BLOCK_RE, REF_RE, SOURCE_RE
from ledger.models import AntiPatternFinding, QueryEvent, RoleType, Severity, TableMetadata

SEVERITY_RANK: dict[Severity, int] = {
    Severity.LOW: 1,
    Severity.MEDIUM: 2,
    Severity.HIGH: 3,
    Severity.CRITICAL: 4,
}


@dataclass
class FileCheckViolation:
    file_path: Path
    finding: AntiPatternFinding


def _resolve_dbt_jinja(raw_sql: str) -> str:
    cleaned = CONFIG_BLOCK_RE.sub("", raw_sql).strip()
    cleaned = REF_RE.sub(lambda m: f"analytics.{m.group(1)}", cleaned)
    cleaned = SOURCE_RE.sub(lambda m: f"{m.group(1)}.{m.group(2)}", cleaned)
    return cleaned


def collect_sql_files(paths: list[Path]) -> list[Path]:
    files: list[Path] = []
    seen: set[Path] = set()
    for p in paths:
        if not p.exists():
            continue
        if p.is_file() and p.suffix.lower() == ".sql":
            rp = p.resolve()
            if rp not in seen:
                seen.add(rp)
                files.append(p)
        elif p.is_dir():
            for child in sorted(p.rglob("*.sql")):
                rp = child.resolve()
                if rp not in seen:
                    seen.add(rp)
                    files.append(child)
    return files


def check_sql_paths(
    paths: list[Path],
    *,
    dialect: str = "duckdb",
    catalog_map: dict[str, TableMetadata] | None = None,
    fail_on: Severity | None = Severity.HIGH,
) -> tuple[list[FileCheckViolation], bool]:
    """Lint SQL / dbt model files for FinOps AST anti-patterns; returns (violations, should_fail)."""
    sql_files = collect_sql_files(paths)
    cat = catalog_map or {}
    violations: list[FileCheckViolation] = []
    now = datetime.now(timezone.utc)

    for idx, sql_file in enumerate(sql_files):
        raw_sql = sql_file.read_text(encoding="utf-8")
        resolved = _resolve_dbt_jinja(raw_sql)
        if not resolved.strip():
            continue
        ev = QueryEvent(
            query_id=f"check_{idx}",
            dialect=dialect,
            sql=resolved,
            user_name="ci_gate",
            role_type=RoleType.ANALYST,
            timestamp=now,
            bytes_scanned=0,
            estimated_cost_usd=0.0,
        )
        for finding in analyze_query_ast(ev, cat):
            violations.append(FileCheckViolation(file_path=sql_file, finding=finding))

    if fail_on is None:
        return violations, False

    threshold = SEVERITY_RANK[fail_on]
    should_fail = any(SEVERITY_RANK[v.finding.severity] >= threshold for v in violations)
    return violations, should_fail
