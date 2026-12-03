"""Automated PR / unified diff patch generator for dbt models, schedules, and SQL rewrites."""

from __future__ import annotations

import difflib
import re
from pathlib import Path

import yaml

from ledger.ingest.dbt_loader import CONFIG_BLOCK_RE, DbtModelSpec
from ledger.models import (
    AntiPatternFinding,
    PartitionRecommendation,
    PatchProposal,
    TableLineageNode,
)


def _make_diff(old_text: str, new_text: str, rel_path: str) -> str:
    lines = difflib.unified_diff(
        old_text.splitlines(keepends=True),
        new_text.splitlines(keepends=True),
        fromfile=f"a/{rel_path}",
        tofile=f"b/{rel_path}",
    )
    return "".join(lines)


def generate_patches(
    *,
    dbt_models: dict[str, DbtModelSpec],
    dbt_project_dir: Path | None,
    table_nodes: list[TableLineageNode],
    partition_recs: list[PartitionRecommendation],
    anti_patterns: list[AntiPatternFinding],
    patches_out_dir: Path | None = None,
    apply_changes: bool = False,
) -> list[PatchProposal]:
    """Generate unified diff PR patches for zombie deprecation, clustering, and SQL rewrites."""
    patches: list[PatchProposal] = []
    patch_idx = 1

    def next_id(prefix: str) -> str:
        nonlocal patch_idx
        pid = f"{prefix}-{patch_idx:03d}"
        patch_idx += 1
        return pid

    base_dir = dbt_project_dir or Path(".")

    # 1. Zombie table deprecation patches (disable dbt model + clean schedules.yml)
    zombie_nodes = [n for n in table_nodes if n.is_zombie]
    dead_model_names: set[str] = set()
    for zn in zombie_nodes:
        spec = dbt_models.get(zn.table_name)
        if not spec or not spec.file_path.exists():
            continue
        dead_model_names.add(spec.model_name)
        old_sql = spec.raw_sql
        if "enabled=false" in old_sql.lower():
            continue

        if CONFIG_BLOCK_RE.search(old_sql):
            new_sql = CONFIG_BLOCK_RE.sub(
                lambda m: m.group(0).replace(")", ", enabled=false)"),
                old_sql,
                count=1,
            )
        else:
            new_sql = "{{ config(enabled=false) }}\n\n" + old_sql

        banner = (
            f"-- [LEDGER FINOPS] Deprecated zombie model: 0 consumer reads in 30d.\n"
            f"-- Estimated savings: ${zn.zombie_savings_monthly_usd:.2f}/mo\n"
        )
        new_sql = banner + new_sql
        rel = spec.file_path.relative_to(base_dir).as_posix() if dbt_project_dir else spec.file_path.name
        diff = _make_diff(old_sql, new_sql, rel)
        if apply_changes:
            spec.file_path.write_text(new_sql, encoding="utf-8")

        patches.append(
            PatchProposal(
                patch_id=next_id("ZMB"),
                category="zombie_deprecation",
                title=f"Deprecate dead model {zn.table_name}",
                target_file=rel,
                table_name=zn.table_name,
                estimated_monthly_savings_usd=zn.zombie_savings_monthly_usd,
                unified_diff=diff,
                applied=apply_changes,
            )
        )

    # Remove zombie models from schedules.yml
    if dbt_project_dir and dead_model_names:
        sched_path = dbt_project_dir / "schedules.yml"
        if sched_path.exists():
            old_sched = sched_path.read_text(encoding="utf-8")
            parsed = yaml.safe_load(old_sched) or {}
            models_sched = dict(parsed.get("models", {}) or {})
            removed_savings = sum(n.zombie_savings_monthly_usd for n in zombie_nodes if n.table_name.split(".")[-1] in models_sched)
            changed = False
            for dm in sorted(dead_model_names):
                if dm in models_sched:
                    models_sched.pop(dm)
                    changed = True
            if changed:
                parsed["models"] = models_sched
                new_sched = yaml.safe_dump(parsed, sort_keys=False)
                diff = _make_diff(old_sched, new_sched, "schedules.yml")
                if apply_changes:
                    sched_path.write_text(new_sched, encoding="utf-8")
                patches.append(
                    PatchProposal(
                        patch_id=next_id("SCH"),
                        category="zombie_deprecation",
                        title=f"Unschedule {len(dead_model_names)} zombie model(s) in schedules.yml",
                        target_file="schedules.yml",
                        estimated_monthly_savings_usd=0.0 if removed_savings == 0 else 0.0,  # Avoid double counting with ZMB patches
                        unified_diff=diff,
                        applied=apply_changes,
                    )
                )

    # 2. Partitioning & clustering patches on live dbt models
    for rec in partition_recs:
        spec = dbt_models.get(rec.table_name)
        if not spec or not spec.file_path.exists():
            continue
        old_sql = spec.raw_sql
        add_parts: list[str] = []
        if rec.recommended_partition_keys:
            pk = rec.recommended_partition_keys[0]
            add_parts.append(f"partition_by={{'field': '{pk}', 'data_type': 'date'}}")
        if rec.recommended_cluster_keys:
            ck = ", ".join(f"'{c}'" for c in rec.recommended_cluster_keys)
            add_parts.append(f"cluster_by=[{ck}]")
        if not add_parts:
            continue

        addition = ", ".join(add_parts)
        if CONFIG_BLOCK_RE.search(old_sql):
            new_sql = CONFIG_BLOCK_RE.sub(
                lambda m: re.sub(r"\)\s*\}\}", f", {addition}) }}}}", m.group(0)),
                old_sql,
                count=1,
            )
        else:
            new_sql = f"{{{{ config({addition}) }}}}\n\n" + old_sql

        rel = spec.file_path.relative_to(base_dir).as_posix() if dbt_project_dir else spec.file_path.name
        diff = _make_diff(old_sql, new_sql, rel)
        if apply_changes:
            spec.file_path.write_text(new_sql, encoding="utf-8")

        patches.append(
            PatchProposal(
                patch_id=next_id("PRT"),
                category="partition_cluster",
                title=f"Add partition/cluster keys to {rec.table_name}",
                target_file=rel,
                table_name=rec.table_name,
                estimated_monthly_savings_usd=rec.estimated_monthly_savings_usd,
                unified_diff=diff,
                applied=apply_changes,
            )
        )

    # 3. Query rewrite advisory patch bundle for top anti-patterns
    rewrite_candidates = [ap for ap in anti_patterns if ap.suggested_rewrite][:5]
    if rewrite_candidates:
        old_lines = ["-- Existing high-cost queries detected by Ledger\n"]
        new_lines = ["-- Ledger recommended SARGable / column-pruned rewrites\n"]
        total_rw_savings = 0.0
        for idx, ap in enumerate(rewrite_candidates, 1):
            total_rw_savings += ap.monthly_cost_impact_usd
            old_lines.append(f"-- [{ap.rule_id}] user={ap.user_name} est_waste=${ap.monthly_cost_impact_usd:.2f}/mo\n")
            old_lines.append(f"{ap.original_snippet};\n\n")
            new_lines.append(f"-- [{ap.rule_id}] Rewrite suggestion:\n")
            new_lines.append(f"{ap.suggested_rewrite};\n\n")
        diff = _make_diff("".join(old_lines), "".join(new_lines), "queries/recommended_rewrites.sql")
        patches.append(
            PatchProposal(
                patch_id=next_id("SQL"),
                category="query_rewrite",
                title=f"Rewrite top {len(rewrite_candidates)} costly SQL anti-patterns",
                target_file="queries/recommended_rewrites.sql",
                estimated_monthly_savings_usd=round(total_rw_savings, 2),
                unified_diff=diff,
                applied=False,
            )
        )

    if patches_out_dir is not None:
        patches_out_dir.mkdir(parents=True, exist_ok=True)
        for p in patches:
            safe_name = re.sub(r"[^a-zA-Z0-9_-]+", "_", f"{p.patch_id}_{p.title[:36]}").strip("_")
            (patches_out_dir / f"{safe_name}.patch").write_text(p.unified_diff, encoding="utf-8")

    return patches
