"""Automated GitHub PR Bot using git + GitHub CLI (`gh`)."""

from __future__ import annotations

import shutil
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from ledger.models import FinOpsReport
from ledger.report.html_report import render_markdown_report


def build_pr_payload(report: FinOpsReport) -> tuple[str, str, str]:
    """Return (branch_name, pr_title, pr_body_markdown) for a FinOpsReport."""
    s = report.summary
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M")
    branch = f"finops/costgraft-fixes-{stamp}"
    title = (
        f"perf(finops): save ${s.total_estimated_monthly_savings_usd:,.0f}/mo "
        f"({s.savings_pct:.0f}% spend) — {s.zombie_table_count} zombies & {s.partition_issue_count} layout fixes"
    )
    body = render_markdown_report(report)
    return branch, title, body


def open_finops_pr(
    report: FinOpsReport,
    *,
    repo_dir: Path,
    base_branch: str = "main",
    patches_dir: Path | None = None,
    dry_run: bool = True,
) -> dict[str, Any]:
    """Create a branch, apply dbt patches, commit, push, and open a GitHub PR via `gh`."""
    branch, title, body = build_pr_payload(report)
    if dry_run:
        return {
            "dry_run": True,
            "branch": branch,
            "base_branch": base_branch,
            "title": title,
            "body_preview": body[:600],
            "patch_count": len(report.patches),
        }

    gh_bin = shutil.which("gh")
    if not gh_bin:
        raise RuntimeError("GitHub CLI (`gh`) not found on PATH. Install from https://cli.github.com/")

    def _run(cmd: list[str]) -> str:
        proc = subprocess.run(cmd, cwd=repo_dir, capture_output=True, text=True, check=True)
        return proc.stdout.strip()

    _run(["git", "checkout", "-b", branch])
    if patches_dir and patches_dir.exists():
        for patch_file in sorted(patches_dir.glob("*.patch")):
            if patch_file.name.startswith(("ZMB-", "SCH-", "PRT-")):
                subprocess.run(["git", "apply", "--whitespace=nowarn", str(patch_file)], cwd=repo_dir, check=False)

    _run(["git", "add", "-A"])
    _run(["git", "commit", "-m", title])
    _run(["git", "push", "-u", "origin", branch])

    body_file = repo_dir / ".costgraft_pr_body.md"
    body_file.write_text(body, encoding="utf-8")
    try:
        pr_url = _run(
            [
                gh_bin,
                "pr",
                "create",
                "--base",
                base_branch,
                "--head",
                branch,
                "--title",
                title,
                "--body-file",
                str(body_file),
            ]
        )
    finally:
        body_file.unlink(missing_ok=True)

    return {
        "dry_run": False,
        "branch": branch,
        "title": title,
        "pr_url": pr_url,
    }
