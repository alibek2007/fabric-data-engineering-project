"""Render a RunResult as (a) a short Telegram HTML message and (b) a standalone HTML report."""
from __future__ import annotations

import html
from collections import Counter

from .runner import DatasetResult, RunResult

TELEGRAM_LIMIT = 4000   # Telegram hard limit is 4096 chars per message


def _status(d: DatasetResult) -> tuple[str, str]:
    if d.skipped:
        return "⏭️", "skipped"
    if d.error:
        return "💥", "error"
    if d.failed_errors:
        return "❌", "failed"
    if d.failed_warnings:
        return "⚠️", "passed with warnings"
    return "✅", "passed"


def telegram_summary(run: RunResult, max_failures_per_dataset: int = 4) -> str:
    e = html.escape
    ok = sum(1 for d in run.datasets if d.success and not d.skipped)
    checked = [d for d in run.datasets if not d.skipped]
    head = "✅ <b>Data quality: all checks passed</b>" if run.success else "❌ <b>Data quality: failures found</b>"
    lines = [head,
             f"<i>{run.run_at:%Y-%m-%d %H:%M} UTC · source: {e(run.source)} · trigger: {e(run.trigger)} · run {run.run_id}</i>",
             f"Datasets OK: <b>{ok}/{len(checked)}</b>"
             + (f" (skipped {len(run.datasets) - len(checked)})" if len(checked) != len(run.datasets) else ""),
             ""]
    for d in run.datasets:
        icon, label = _status(d)
        if d.skipped or d.error:
            lines.append(f"{icon} <b>{e(d.title)}</b> — {label}: <i>{e(d.error or '')[:160]}</i>")
            continue
        lines.append(f"{icon} <b>{e(d.title)}</b> — {d.successful}/{d.evaluated} ({d.success_pct:.0f} %), "
                     f"{d.rows_checked:,} rows")
        failures = d.failed_errors + d.failed_warnings
        for c in failures[:max_failures_per_dataset]:
            mark = "•" if c.severity == "error" else "◦"
            lines.append(f"   {mark} {e(c.description)}\n      <code>{e(c.observed)[:120]}</code>")
        if len(failures) > max_failures_per_dataset:
            lines.append(f"   … and {len(failures) - max_failures_per_dataset} more (see HTML report)")
    text = "\n".join(lines)
    return text if len(text) <= TELEGRAM_LIMIT else text[:TELEGRAM_LIMIT - 40] + "\n… (truncated, see report)"


def html_report(run: RunResult) -> str:
    e = html.escape
    cats = Counter(c.category for d in run.datasets for c in d.checks if not c.success)
    cards, sections = [], []
    for d in run.datasets:
        icon, label = _status(d)
        css = {"passed": "ok", "passed with warnings": "warn", "skipped": "skip"}.get(label, "bad")
        cards.append(f"""<a class="card {css}" href="#{d.dataset}"><div class="t">{e(d.title)}</div>
            <div class="v">{icon} {d.success_pct:.0f}%</div><div class="s">{label} · {d.successful}/{d.evaluated} checks</div></a>""")
        if d.skipped or d.error:
            body = f'<p class="note">{e(label.capitalize())}: {e(d.error or "")}</p>'
        else:
            rows = "".join(
                f"""<tr class="{'pass' if c.success else ('fail' if c.severity == 'error' else 'warnrow')}">
                    <td>{'✔' if c.success else ('✘' if c.severity == 'error' else '!')}</td><td>{e(c.category)}</td>
                    <td>{e(c.description)}<div class="x">{e(c.expectation)}{' · ' + e(c.column) if c.column else ''}</div></td>
                    <td>{e(c.observed)}</td><td>{e(c.details)}</td></tr>"""
                for c in sorted(d.checks, key=lambda c: (c.success, c.severity != "error")))
            body = f"""<p class="note">{d.rows_checked:,} rows checked</p>
              <table><thead><tr><th></th><th>Category</th><th>Check</th><th>Observed</th><th>Expected / sample</th></tr></thead>
              <tbody>{rows}</tbody></table>"""
        sections.append(f'<section id="{d.dataset}"><h2>{icon} {e(d.title)}</h2>{body}</section>')

    cat_html = " ".join(f'<span class="chip">{e(k)}: {v}</span>' for k, v in cats.most_common()) or "none"
    verdict = "All checks passed" if run.success else "Failures found"
    return f"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Data quality report · {run.run_at:%Y-%m-%d %H:%M} UTC</title>
<style>
 :root {{ --ok:#1a7f37; --bad:#cf222e; --warn:#9a6700; --skip:#6e7781; --bg:#f6f8fa; --fg:#1f2328; --line:#d0d7de; }}
 @media (prefers-color-scheme: dark) {{ :root {{ --bg:#0d1117; --fg:#e6edf3; --line:#30363d; }} }}
 body {{ font: 14px/1.45 system-ui, -apple-system, Segoe UI, sans-serif; margin: 0; background: var(--bg); color: var(--fg); }}
 main {{ max-width: 1180px; margin: auto; padding: 24px; }}
 h1 {{ margin: 0 0 4px; font-size: 24px; }} h2 {{ font-size: 18px; margin: 28px 0 8px; }}
 .meta {{ opacity: .75; margin-bottom: 18px; }}
 .cards {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr)); gap: 12px; }}
 .card {{ display:block; text-decoration:none; color:inherit; border:1px solid var(--line); border-left:6px solid; border-radius:8px; padding:12px; }}
 .card.ok {{ border-left-color: var(--ok); }} .card.bad {{ border-left-color: var(--bad); }}
 .card.warn {{ border-left-color: var(--warn); }} .card.skip {{ border-left-color: var(--skip); }}
 .card .t {{ font-weight: 600; }} .card .v {{ font-size: 26px; font-variant-numeric: tabular-nums; }} .card .s {{ opacity: .75; }}
 table {{ width: 100%; border-collapse: collapse; }} th, td {{ text-align: left; vertical-align: top; padding: 6px 8px; border-bottom: 1px solid var(--line); }}
 th {{ font-size: 12px; text-transform: uppercase; letter-spacing: .04em; opacity: .7; }}
 tr.fail td:first-child {{ color: var(--bad); font-weight: 700; }} tr.warnrow td:first-child {{ color: var(--warn); font-weight: 700; }}
 tr.pass td:first-child {{ color: var(--ok); }} tr.fail {{ background: color-mix(in srgb, var(--bad) 7%, transparent); }}
 .x {{ font-family: ui-monospace, Consolas, monospace; font-size: 12px; opacity: .65; }}
 td:nth-child(4), td:nth-child(5) {{ font-family: ui-monospace, Consolas, monospace; font-size: 12px; word-break: break-word; }}
 .chip {{ display:inline-block; border:1px solid var(--line); border-radius: 999px; padding: 1px 10px; margin-right: 4px; }}
 .note {{ opacity: .8; }}
</style></head><body><main>
<h1>{'✅' if run.success else '❌'} {verdict}</h1>
<div class="meta">Run <code>{run.run_id}</code> · {run.run_at:%Y-%m-%d %H:%M:%S} UTC · source <b>{e(run.source)}</b> ·
 trigger <b>{e(run.trigger)}</b> · engine Great Expectations</div>
<div class="cards">{''.join(cards)}</div>
<p>Failed checks by category: {cat_html}</p>
{''.join(sections)}
</main></body></html>"""
