"""Self-contained interactive HTML & Markdown FinOps report generator."""

from __future__ import annotations

import html
import json

from ledger.models import FinOpsReport


def _fmt_bytes(num_bytes: int) -> str:
    val = float(num_bytes)
    for unit in ("B", "KB", "MB", "GB", "TB", "PB"):
        if abs(val) < 1024.0:
            return f"{val:.1f} {unit}"
        val /= 1024.0
    return f"{val:.1f} EB"


def render_markdown_report(report: FinOpsReport) -> str:
    """Render an executive Markdown FinOps report suitable for PR comments or Slack."""
    s = report.summary
    lines = [
        "# Ledger FinOps & Anti-Pattern Audit Report",
        "",
        f"- **Generated:** {report.generated_at.strftime('%Y-%m-%d %H:%M UTC')}",
        f"- **Lookback Window:** {report.lookback_days} days",
        f"- **Tables Analyzed:** {s.total_tables_analyzed} | **Queries Analyzed:** {s.total_queries_analyzed}",
        f"- **Current Monthly Spend:** `${s.total_monthly_spend_usd:,.2f}/mo`",
        f"- **Estimated Monthly Savings:** **`${s.total_estimated_monthly_savings_usd:,.2f}/mo` ({s.savings_pct:.1f}%)**",
        "",
        "## 1. Zombie Tables & Dead Marts",
        "",
        "| Table | Layer | Producer Runs (30d) | Consumer Reads (30d) | Est. Savings/mo | Reason |",
        "|---|---|---:|---:|---:|---|",
    ]
    for t in report.tables:
        if t.is_zombie:
            lines.append(
                f"| `{t.table_name}` | {t.layer} | {t.producer_runs_30d} | "
                f"{t.direct_consumer_reads_30d} | **${t.zombie_savings_monthly_usd:,.2f}** | {t.zombie_reason} |"
            )

    lines.extend(
        [
            "",
            "## 2. Partition-Pruning & Clustering Recommendations",
            "",
            "| Table | Pruning Failure | Recommended Partition | Recommended Cluster | Est. Savings/mo |",
            "|---|---:|---|---|---:|",
        ]
    )
    for r in report.partition_recommendations:
        part = ", ".join(r.recommended_partition_keys) or "—"
        clust = ", ".join(r.recommended_cluster_keys) or "—"
        lines.append(
            f"| `{r.table_name}` | {r.pruning_failure_rate * 100:.0f}% | `{part}` | `{clust}` | **${r.estimated_monthly_savings_usd:,.2f}** |"
        )

    if report.benchmarks:
        lines.extend(
            [
                "",
                "## 3. Real Parquet Physical Layout Benchmarks (DuckDB EXPLAIN ANALYZE)",
                "",
                "| Table | Before (ms) | After (ms) | Speedup | Bytes Scanned (Before → After) | Scan Reduction |",
                "|---|---:|---:|---:|---|---:|",
            ]
        )
        for b in report.benchmarks:
            b_bytes = _fmt_bytes(b.before_bytes_scanned) if b.before_bytes_scanned else "—"
            a_bytes = _fmt_bytes(b.after_bytes_scanned) if b.after_bytes_scanned else "—"
            lines.append(
                f"| `{b.table_name}` | {b.before_exec_ms:.2f} ms | {b.after_exec_ms:.2f} ms | "
                f"**{b.speedup_factor:.2f}x** | {b_bytes} → {a_bytes} | "
                f"**{b.scan_reduction_pct:.1f}%** ({b.after_row_groups_pruned_est}/{b.after_row_groups_total} RG pruned) |"
            )

    lines.extend(
        [
            "",
            "## 4. Top SQL Anti-Patterns (`sqlglot` AST)",
            "",
            "| Rule | Severity | Table | Cost Impact/mo | Suggested Fix |",
            "|---|---|---|---:|---|",
        ]
    )
    for ap in report.anti_patterns[:10]:
        lines.append(
            f"| `{ap.rule_id}` | {ap.severity.value.upper()} | `{ap.table_name or '—'}` | "
            f"${ap.monthly_cost_impact_usd:,.2f} | `{ap.suggested_rewrite or ''}` |"
        )

    lines.extend(["", f"## 5. Automated PR Patches Generated: {len(report.patches)}", ""])
    for p in report.patches:
        lines.append(f"- **{p.patch_id}** (`{p.category}`): {p.title} → `{p.target_file}`")

    return "\n".join(lines) + "\n"


def render_html_report(report: FinOpsReport) -> str:
    """Render a zero-dependency interactive HTML FinOps dashboard."""
    s = report.summary
    report_json = html.escape(report.model_dump_json(), quote=False)
    # Safely embed raw JSON inside a <script type="application/json"> tag
    raw_json_for_script = report.model_dump_json().replace("</", "<\\/")

    zombie_rows = "".join(
        f"""
        <tr>
          <td><span class="mono">{html.escape(t.table_name)}</span></td>
          <td><span class="badge badge-muted">{html.escape(t.layer)}</span></td>
          <td class="num">{t.producer_runs_30d}</td>
          <td class="num">{t.direct_consumer_reads_30d}</td>
          <td class="num">{_fmt_bytes(t.size_bytes)}</td>
          <td class="num strong-rose">${t.zombie_savings_monthly_usd:,.2f}/mo</td>
          <td class="muted">{html.escape(t.zombie_reason or '')}</td>
        </tr>
        """
        for t in report.tables
        if t.is_zombie
    )

    part_cards = "".join(
        f"""
        <div class="subcard">
          <div class="subcard-head">
            <div>
              <span class="mono strong">{html.escape(r.table_name)}</span>
              <span class="badge badge-amber">{r.pruning_failure_rate * 100:.0f}% Full Scan Rate</span>
            </div>
            <div class="strong-emerald">${r.estimated_monthly_savings_usd:,.2f}/mo est. savings</div>
          </div>
          <p class="muted">{html.escape(r.rationale)}</p>
          <div class="kv-row">
            <div><span class="kv-lbl">Current:</span> <code>partition={r.current_partition_keys or 'none'}</code> <code>cluster={r.current_cluster_keys or 'none'}</code></div>
            <div><span class="kv-lbl">Recommended:</span> <code class="code-good">partition={r.recommended_partition_keys or 'none'}</code> <code class="code-good">cluster={r.recommended_cluster_keys or 'none'}</code></div>
          </div>
          <table class="mini-table">
            <thead><tr><th>Predicate Column</th><th>Dominant Op</th><th>Queries</th><th>Bytes Scanned</th><th>Non-SARGable</th><th>Cardinality</th><th>Role</th></tr></thead>
            <tbody>
              {"".join(
                  f'<tr><td class="mono">{html.escape(ps.column_name)}</td><td><code>{html.escape(ps.operator)}</code></td>'
                  f'<td class="num">{ps.query_count}</td><td class="num">{_fmt_bytes(ps.total_bytes_scanned)}</td>'
                  f'<td class="num">{ps.non_sargable_count}</td><td class="num">{ps.distinct_count if ps.distinct_count is not None else "—"}</td>'
                  f'<td><span class="badge badge-blue">{ps.recommended_role}</span></td></tr>'
                  for ps in r.predicate_stats
              )}
            </tbody>
          </table>
        </div>
        """
        for r in report.partition_recommendations
    )

    bench_rows = "".join(
        f"""
        <tr>
          <td class="mono">{html.escape(b.table_name)}</td>
          <td class="muted">{html.escape(b.before_layout)}</td>
          <td class="muted">{html.escape(b.after_layout)}</td>
          <td class="num">{b.before_exec_ms:.2f} ms</td>
          <td class="num strong-emerald">{b.after_exec_ms:.2f} ms</td>
          <td class="num">{_fmt_bytes(b.before_bytes_scanned)} &rarr; <span class="strong-emerald">{_fmt_bytes(b.after_bytes_scanned)}</span></td>
          <td class="num"><span class="badge badge-emerald">{b.speedup_factor:.2f}x</span></td>
          <td class="num strong-emerald">{b.scan_reduction_pct:.1f}% ({b.after_row_groups_pruned_est}/{b.after_row_groups_total} RG pruned)</td>
        </tr>
        """
        for b in report.benchmarks
    )

    ap_rows = "".join(
        f"""
        <tr class="ap-row" data-sev="{html.escape(ap.severity.value)}" data-rule="{html.escape(ap.rule_id)}">
          <td><span class="badge badge-{ap.severity.value}">{ap.severity.value.upper()}</span></td>
          <td class="mono">{html.escape(ap.rule_id)}</td>
          <td class="mono">{html.escape(ap.table_name or '—')}</td>
          <td class="num strong-amber">${ap.monthly_cost_impact_usd:,.2f}/mo</td>
          <td>
            <div class="strong">{html.escape(ap.title)}</div>
            <div class="muted small">{html.escape(ap.description)}</div>
            <div class="sql-compare">
              <div><span class="kv-lbl">Before:</span> <code>{html.escape(ap.original_snippet)}</code></div>
              <div><span class="kv-lbl">Fix:</span> <code class="code-good">{html.escape(ap.suggested_rewrite or '')}</code></div>
            </div>
          </td>
        </tr>
        """
        for ap in report.anti_patterns
    )

    patch_blocks = "".join(
        f"""
        <div class="patch-card">
          <div class="patch-head">
            <div>
              <span class="badge badge-blue">{html.escape(p.patch_id)}</span>
              <span class="strong">{html.escape(p.title)}</span>
              <span class="mono muted">({html.escape(p.target_file)})</span>
            </div>
            <div class="patch-actions">
              <span class="strong-emerald">${p.estimated_monthly_savings_usd:,.2f}/mo</span>
              <button class="btn-copy" onclick="copyPatch('{html.escape(p.patch_id)}')">Copy Diff</button>
            </div>
          </div>
          <pre class="diff-view" id="patch-{html.escape(p.patch_id)}">{_colorize_diff(p.unified_diff)}</pre>
        </div>
        """
        for p in report.patches
    )

    col_edge_rows = "".join(
        f"""
        <tr>
          <td class="mono">{html.escape(ce.source_table)}.<span class="strong">{html.escape(ce.source_column)}</span></td>
          <td class="muted">→ ({html.escape(ce.transform_kind)}) →</td>
          <td class="mono">{html.escape(ce.target_table)}.<span class="strong">{html.escape(ce.target_column)}</span></td>
        </tr>
        """
        for ce in report.column_lineage[:40]
    )

    _ = report_json
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Ledger — Warehouse FinOps &amp; Anti-Pattern Report</title>
  <style>
    :root {{
      --bg: #090d16;
      --panel: #111827;
      --panel-2: #161f30;
      --border: #243047;
      --text: #e5edf7;
      --muted: #93a4bd;
      --emerald: #34d399;
      --rose: #fb7185;
      --amber: #fbbf24;
      --blue: #60a5fa;
      --purple: #a78bfa;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Inter, sans-serif;
      background: var(--bg);
      color: var(--text);
      line-height: 1.5;
    }}
    .container {{ max-width: 1360px; margin: 0 auto; padding: 24px 28px 60px; }}
    header {{
      display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center;
      border-bottom: 1px solid var(--border); padding-bottom: 18px; margin-bottom: 24px; gap: 16px;
    }}
    h1 {{ margin: 0; font-size: 1.65rem; letter-spacing: -0.02em; }}
    .subtitle {{ color: var(--muted); font-size: 0.92rem; margin-top: 4px; }}
    .kpi-grid {{
      display: grid; grid-template-columns: repeat(auto-fit, minmax(210px, 1fr));
      gap: 14px; margin-bottom: 26px;
    }}
    .kpi {{
      background: var(--panel); border: 1px solid var(--border); border-radius: 12px;
      padding: 16px 18px;
    }}
    .kpi-label {{ color: var(--muted); font-size: 0.78rem; text-transform: uppercase; letter-spacing: 0.06em; }}
    .kpi-val {{ font-size: 1.6rem; font-weight: 700; margin-top: 6px; }}
    .kpi-sub {{ color: var(--muted); font-size: 0.82rem; margin-top: 4px; }}
    .section {{
      background: var(--panel); border: 1px solid var(--border); border-radius: 12px;
      padding: 20px; margin-bottom: 22px;
    }}
    .section h2 {{ margin: 0 0 14px; font-size: 1.15rem; display: flex; align-items: center; gap: 10px; }}
    .tabs {{ display: flex; gap: 8px; flex-wrap: wrap; margin-bottom: 18px; }}
    .tab-btn {{
      background: var(--panel-2); color: var(--muted); border: 1px solid var(--border);
      padding: 8px 14px; border-radius: 8px; cursor: pointer; font-weight: 600; font-size: 0.86rem;
    }}
    .tab-btn.active {{ background: #1e293b; color: var(--text); border-color: var(--blue); }}
    .tab-panel {{ display: none; }}
    .tab-panel.active {{ display: block; }}
    table {{ width: 100%; border-collapse: collapse; font-size: 0.88rem; }}
    th, td {{ text-align: left; padding: 10px 10px; border-bottom: 1px solid var(--border); vertical-align: top; }}
    th {{ color: var(--muted); font-size: 0.77rem; text-transform: uppercase; letter-spacing: 0.05em; }}
    .num {{ text-align: right; font-variant-numeric: tabular-nums; }}
    .mono {{ font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: 0.84rem; }}
    code {{
      font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
      background: #0d1424; border: 1px solid #22304a; border-radius: 5px;
      padding: 2px 6px; font-size: 0.81rem; color: #cbd5e1; word-break: break-word;
    }}
    .code-good {{ border-color: rgba(52, 211, 153, 0.45); color: #a7f3d0; }}
    .strong {{ font-weight: 600; }}
    .strong-emerald {{ color: var(--emerald); font-weight: 700; }}
    .strong-rose {{ color: var(--rose); font-weight: 700; }}
    .strong-amber {{ color: var(--amber); font-weight: 700; }}
    .muted {{ color: var(--muted); }}
    .small {{ font-size: 0.82rem; }}
    .badge {{
      display: inline-block; padding: 2px 8px; border-radius: 999px; font-size: 0.74rem;
      font-weight: 700; border: 1px solid transparent;
    }}
    .badge-muted {{ background: #1e293b; color: #cbd5e1; border-color: #334155; }}
    .badge-emerald {{ background: rgba(52, 211, 153, 0.14); color: var(--emerald); border-color: rgba(52, 211, 153, 0.35); }}
    .badge-rose, .badge-critical {{ background: rgba(251, 113, 133, 0.14); color: var(--rose); border-color: rgba(251, 113, 133, 0.35); }}
    .badge-amber, .badge-high {{ background: rgba(251, 191, 36, 0.14); color: var(--amber); border-color: rgba(251, 191, 36, 0.35); }}
    .badge-medium {{ background: rgba(96, 165, 250, 0.14); color: var(--blue); border-color: rgba(96, 165, 250, 0.35); }}
    .badge-low, .badge-blue {{ background: rgba(96, 165, 250, 0.14); color: var(--blue); border-color: rgba(96, 165, 250, 0.35); }}
    .subcard {{
      background: var(--panel-2); border: 1px solid var(--border); border-radius: 10px;
      padding: 16px; margin-bottom: 14px;
    }}
    .subcard-head {{ display: flex; justify-content: space-between; align-items: center; gap: 12px; flex-wrap: wrap; }}
    .kv-row {{ display: flex; gap: 18px; flex-wrap: wrap; margin: 10px 0 12px; font-size: 0.85rem; }}
    .kv-lbl {{ color: var(--muted); font-weight: 600; margin-right: 4px; }}
    .mini-table {{ font-size: 0.82rem; margin-top: 8px; }}
    .sql-compare {{ display: grid; gap: 6px; margin-top: 8px; }}
    .patch-card {{
      background: var(--panel-2); border: 1px solid var(--border); border-radius: 10px;
      margin-bottom: 14px; overflow: hidden;
    }}
    .patch-head {{
      display: flex; justify-content: space-between; align-items: center; padding: 12px 16px;
      border-bottom: 1px solid var(--border); gap: 12px; flex-wrap: wrap;
    }}
    .patch-actions {{ display: flex; align-items: center; gap: 12px; }}
    .btn-copy {{
      background: #1e293b; color: var(--text); border: 1px solid var(--border);
      padding: 5px 10px; border-radius: 6px; cursor: pointer; font-size: 0.78rem;
    }}
    .btn-copy:hover {{ border-color: var(--blue); }}
    .diff-view {{
      margin: 0; padding: 14px 16px; overflow-x: auto; font-size: 0.8rem;
      background: #0a0f1a; font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
    }}
    .diff-add {{ color: #4ade80; display: block; }}
    .diff-del {{ color: #fb7185; display: block; }}
    .diff-hdr {{ color: #60a5fa; display: block; }}
    .graph-wrap {{ overflow-x: auto; background: #0a0f1a; border: 1px solid var(--border); border-radius: 10px; padding: 12px; }}
    .graph-legend {{ display: flex; gap: 18px; font-size: 0.82rem; color: var(--muted); margin-bottom: 10px; flex-wrap: wrap; }}
    .dot {{ display: inline-block; width: 10px; height: 10px; border-radius: 50%; margin-right: 6px; }}
    .filter-bar {{ display: flex; gap: 10px; margin-bottom: 12px; flex-wrap: wrap; }}
    .filter-bar select {{
      background: var(--panel-2); color: var(--text); border: 1px solid var(--border);
      padding: 6px 10px; border-radius: 6px;
    }}
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div>
        <h1>Ledger &mdash; Warehouse FinOps &amp; Anti-Pattern Profiler</h1>
        <div class="subtitle">Dead Mart &amp; Cost Killer &bull; Generated {report.generated_at.strftime('%Y-%m-%d %H:%M UTC')} &bull; Lookback: {report.lookback_days} days</div>
      </div>
      <div>
        <span class="badge badge-emerald">Savings Potential: {s.savings_pct:.1f}%</span>
      </div>
    </header>

    <div class="kpi-grid">
      <div class="kpi">
        <div class="kpi-label">Monthly Spend</div>
        <div class="kpi-val">${s.total_monthly_spend_usd:,.2f}</div>
        <div class="kpi-sub">{s.total_queries_analyzed:,} queries across {s.total_tables_analyzed} tables</div>
      </div>
      <div class="kpi">
        <div class="kpi-label">Est. Monthly Savings</div>
        <div class="kpi-val strong-emerald">${s.total_estimated_monthly_savings_usd:,.2f}</div>
        <div class="kpi-sub">${s.total_estimated_monthly_savings_usd * 12:,.0f}/year annualized</div>
      </div>
      <div class="kpi">
        <div class="kpi-label">Zombie Tables</div>
        <div class="kpi-val strong-rose">{s.zombie_table_count}</div>
        <div class="kpi-sub">${s.zombie_monthly_savings_usd:,.2f}/mo wasted on dead rebuilds</div>
      </div>
      <div class="kpi">
        <div class="kpi-label">Partition / Cluster Issues</div>
        <div class="kpi-val strong-amber">{s.partition_issue_count}</div>
        <div class="kpi-sub">${s.partition_monthly_savings_usd:,.2f}/mo scan optimization</div>
      </div>
      <div class="kpi">
        <div class="kpi-label">SQL Anti-Patterns</div>
        <div class="kpi-val">{s.antipattern_count}</div>
        <div class="kpi-sub">${s.antipattern_monthly_savings_usd:,.2f}/mo query rewrite opportunity</div>
      </div>
      <div class="kpi">
        <div class="kpi-label">Automated PR Patches</div>
        <div class="kpi-val" style="color: var(--blue)">{s.patch_count}</div>
        <div class="kpi-sub">Ready-to-review unified diffs</div>
      </div>
    </div>

    <div class="tabs">
      <button class="tab-btn active" onclick="showTab('overview', this)">Lineage &amp; Zombies</button>
      <button class="tab-btn" onclick="showTab('partitioning', this)">Partitioning &amp; Benchmarks</button>
      <button class="tab-btn" onclick="showTab('antipatterns', this)">SQL Anti-Patterns</button>
      <button class="tab-btn" onclick="showTab('patches', this)">PR Patches ({s.patch_count})</button>
      <button class="tab-btn" onclick="showTab('collineage', this)">Column Lineage</button>
    </div>

    <div id="tab-overview" class="tab-panel active">
      <div class="section">
        <h2>Lineage &amp; Cost Attribution Graph</h2>
        <div class="graph-legend">
          <span><span class="dot" style="background:#34d399"></span>Active Table (Consumer Reads &gt; 0)</span>
          <span><span class="dot" style="background:#fb7185"></span>Zombie / Dead Mart Subgraph (0 Consumer Reads in {report.lookback_days}d)</span>
          <span><span class="dot" style="background:#60a5fa"></span>BI / Analyst Consumer</span>
        </div>
        <div class="graph-wrap">
          <svg id="lineage-svg" width="1240" height="470" viewBox="0 0 1240 470"></svg>
        </div>
        <div id="node-inspector" class="subcard" style="margin-top:12px; display:none;"></div>
      </div>

      <div class="section">
        <h2>Zombie Tables &amp; Transitive Dead Marts</h2>
        <table>
          <thead>
            <tr>
              <th>Table</th><th>Layer</th><th class="num">Producer Runs</th>
              <th class="num">Consumer Reads</th><th class="num">Size</th>
              <th class="num">Est. Savings</th><th>Detection Reason</th>
            </tr>
          </thead>
          <tbody>{zombie_rows or '<tr><td colspan="7" class="muted">No zombie tables detected.</td></tr>'}</tbody>
        </table>
      </div>
    </div>

    <div id="tab-partitioning" class="tab-panel">
      <div class="section">
        <h2>Real DuckDB &amp; Parquet Physical Layout Benchmarks</h2>
        <table>
          <thead>
            <tr>
              <th>Table</th><th>Before Layout</th><th>After Layout</th>
              <th class="num">Before</th><th class="num">After</th><th class="num">Bytes Scanned</th>
              <th class="num">Speedup</th><th class="num">Scan Reduction</th>
            </tr>
          </thead>
          <tbody>{bench_rows or '<tr><td colspan="8" class="muted">No benchmarks executed.</td></tr>'}</tbody>
        </table>
      </div>
      <div class="section">
        <h2>Partition &amp; Clustering Recommendations</h2>
        {part_cards or '<p class="muted">No partition pruning issues detected.</p>'}
      </div>
    </div>

    <div id="tab-antipatterns" class="tab-panel">
      <div class="section">
        <h2>sqlglot AST Anti-Pattern Findings</h2>
        <div class="filter-bar">
          <select id="sev-filter" onchange="filterAP()">
            <option value="all">All Severities</option>
            <option value="critical">CRITICAL</option>
            <option value="high">HIGH</option>
            <option value="medium">MEDIUM</option>
          </select>
        </div>
        <table>
          <thead>
            <tr><th>Severity</th><th>Rule</th><th>Table</th><th class="num">Est. Impact</th><th>Finding &amp; Suggested Rewrite</th></tr>
          </thead>
          <tbody>{ap_rows or '<tr><td colspan="5" class="muted">No anti-patterns found.</td></tr>'}</tbody>
        </table>
      </div>
    </div>

    <div id="tab-patches" class="tab-panel">
      <div class="section">
        <h2>Automated PR Patches (Unified Diffs)</h2>
        {patch_blocks or '<p class="muted">No patches generated.</p>'}
      </div>
    </div>

    <div id="tab-collineage" class="tab-panel">
      <div class="section">
        <h2>Column-Level Lineage (sqlglot)</h2>
        <table>
          <thead><tr><th>Source Column</th><th>Transform</th><th>Target Column</th></tr></thead>
          <tbody>{col_edge_rows or '<tr><td colspan="3" class="muted">No column lineage edges extracted.</td></tr>'}</tbody>
        </table>
      </div>
    </div>
  </div>

  <script id="ledger-data" type="application/json">{raw_json_for_script}</script>
  <script>
    const REPORT = JSON.parse(document.getElementById('ledger-data').textContent);

    function showTab(name, btn) {{
      document.querySelectorAll('.tab-panel').forEach(p => p.classList.remove('active'));
      document.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
      document.getElementById('tab-' + name).classList.add('active');
      btn.classList.add('active');
    }}

    function filterAP() {{
      const sev = document.getElementById('sev-filter').value;
      document.querySelectorAll('.ap-row').forEach(row => {{
        row.style.display = (sev === 'all' || row.dataset.sev === sev) ? '' : 'none';
      }});
    }}

    function copyPatch(pid) {{
      const text = document.getElementById('patch-' + pid).innerText;
      navigator.clipboard.writeText(text);
    }}

    (function renderLineage() {{
      const svg = document.getElementById('lineage-svg');
      const tables = REPORT.tables || [];
      const edges = REPORT.table_edges || [];

      const layers = {{ raw: [], staging: [], intermediate: [], mart: [], model: [], consumer: [] }};
      tables.forEach(t => {{
        const l = layers[t.layer] ? t.layer : 'model';
        layers[l].push(t);
      }});

      const consumers = new Set();
      edges.forEach(e => {{
        if (e.target_table.startsWith('consumer:')) consumers.add(e.target_table);
      }});
      Array.from(consumers).sort().forEach(c => {{
        layers.consumer.push({{ table_name: c, layer: 'consumer', is_zombie: false, is_consumer: true }});
      }});

      const colOrder = ['raw', 'staging', 'mart', 'consumer'].filter(k => layers[k].length > 0);
      // Merge model/intermediate into staging/mart visually if needed
      if (layers.intermediate.length) layers.staging.push(...layers.intermediate);
      if (layers.model.length) layers.mart.push(...layers.model);

      const pos = {{}};
      const colX = {{ raw: 40, staging: 330, mart: 650, consumer: 970 }};
      const nodeW = 230, nodeH = 52;

      colOrder.forEach(col => {{
        const list = layers[col];
        const spacing = Math.max(68, Math.min(95, 420 / Math.max(list.length, 1)));
        list.forEach((n, idx) => {{
          pos[n.table_name] = {{
            x: colX[col] || 40,
            y: 26 + idx * spacing,
            data: n
          }};
        }});
      }});

      const ns = "http://www.w3.org/2000/svg";
      const defs = document.createElementNS(ns, 'defs');
      defs.innerHTML = `
        <marker id="arrow" markerWidth="8" markerHeight="8" refX="7" refY="3" orient="auto">
          <path d="M0,0 L0,6 L8,3 z" fill="#475569" />
        </marker>
        <marker id="arrow-rose" markerWidth="8" markerHeight="8" refX="7" refY="3" orient="auto">
          <path d="M0,0 L0,6 L8,3 z" fill="#fb7185" />
        </marker>
      `;
      svg.appendChild(defs);

      edges.forEach(e => {{
        const s = pos[e.source_table];
        const t = pos[e.target_table];
        if (!s || !t) return;
        const x1 = s.x + nodeW;
        const y1 = s.y + nodeH / 2;
        const x2 = t.x;
        const y2 = t.y + nodeH / 2;
        const cx = (x1 + x2) / 2;
        const isDead = s.data.is_zombie || t.data.is_zombie;
        const path = document.createElementNS(ns, 'path');
        path.setAttribute('d', `M${{x1}},${{y1}} C${{cx}},${{y1}} ${{cx}},${{y2}} ${{x2}},${{y2}}`);
        path.setAttribute('fill', 'none');
        path.setAttribute('stroke', isDead ? '#fb7185' : '#475569');
        path.setAttribute('stroke-width', isDead ? '2' : '1.5');
        path.setAttribute('stroke-dasharray', isDead ? '5,4' : 'none');
        path.setAttribute('marker-end', isDead ? 'url(#arrow-rose)' : 'url(#arrow)');
        svg.appendChild(path);
      }});

      Object.values(pos).forEach(p => {{
        const d = p.data;
        const g = document.createElementNS(ns, 'g');
        g.style.cursor = 'pointer';
        const rect = document.createElementNS(ns, 'rect');
        rect.setAttribute('x', p.x);
        rect.setAttribute('y', p.y);
        rect.setAttribute('width', nodeW);
        rect.setAttribute('height', nodeH);
        rect.setAttribute('rx', 8);

        let stroke = '#34d399', fill = '#0f1b24';
        if (d.is_zombie) {{ stroke = '#fb7185'; fill = '#24111a'; }}
        else if (d.is_consumer) {{ stroke = '#60a5fa'; fill = '#101b2e'; }}
        else if (d.layer === 'raw') {{ stroke = '#64748b'; fill = '#111827'; }}

        rect.setAttribute('fill', fill);
        rect.setAttribute('stroke', stroke);
        rect.setAttribute('stroke-width', '1.8');
        g.appendChild(rect);

        const title = document.createElementNS(ns, 'text');
        title.setAttribute('x', p.x + 10);
        title.setAttribute('y', p.y + 21);
        title.setAttribute('fill', '#e5edf7');
        title.setAttribute('font-size', '12');
        title.setAttribute('font-weight', '600');
        title.setAttribute('font-family', 'ui-monospace, monospace');
        const label = d.table_name.replace('consumer:', 'BI: ');
        title.textContent = label.length > 27 ? label.slice(0, 26) + '…' : label;
        g.appendChild(title);

        const sub = document.createElementNS(ns, 'text');
        sub.setAttribute('x', p.x + 10);
        sub.setAttribute('y', p.y + 39);
        sub.setAttribute('fill', d.is_zombie ? '#fda4af' : '#94a3b8');
        sub.setAttribute('font-size', '11');
        if (d.is_consumer) {{
          sub.textContent = 'Downstream Consumer';
        }} else if (d.is_zombie) {{
          sub.textContent = `ZOMBIE • Save $${{d.zombie_savings_monthly_usd.toFixed(0)}}/mo`;
        }} else {{
          sub.textContent = `Reads: ${{d.direct_consumer_reads_30d}} • Prod: $${{(d.producer_monthly_cost_usd || 0).toFixed(0)}}/mo`;
        }}
        g.appendChild(sub);

        g.addEventListener('click', () => {{
          if (d.is_consumer) return;
          const insp = document.getElementById('node-inspector');
          insp.style.display = 'block';
          insp.innerHTML = `
            <div class="subcard-head">
              <span class="mono strong">${{d.table_name}}</span>
              <span class="badge ${{d.is_zombie ? 'badge-rose' : 'badge-emerald'}}">${{d.is_zombie ? 'ZOMBIE' : 'ACTIVE'}}</span>
            </div>
            <p class="muted" style="margin:6px 0 0;">
              Layer: <b>${{d.layer}}</b> &bull;
              Producer runs (30d): <b>${{d.producer_runs_30d}}</b> ($${{d.producer_monthly_cost_usd.toFixed(2)}}/mo) &bull;
              Direct consumer reads: <b>${{d.direct_consumer_reads_30d}}</b> ($${{d.consumer_query_cost_usd.toFixed(2)}}/mo) &bull;
              Downstream active reads: <b>${{d.downstream_active_reads_30d}}</b>
            </p>
            ${{d.zombie_reason ? `<p class="strong-rose" style="margin:6px 0 0;">${{d.zombie_reason}}</p>` : ''}}
          `;
        }});
        svg.appendChild(g);
      }});
    }})();
  </script>
</body>
</html>
"""


def _colorize_diff(diff_text: str) -> str:
    out: list[str] = []
    for line in diff_text.splitlines():
        esc = html.escape(line)
        if line.startswith(("+++", "---", "@@")):
            out.append(f'<span class="diff-hdr">{esc}</span>')
        elif line.startswith("+"):
            out.append(f'<span class="diff-add">{esc}</span>')
        elif line.startswith("-"):
            out.append(f'<span class="diff-del">{esc}</span>')
        else:
            out.append(f"<span>{esc}</span>\n")
    return "".join(out)
