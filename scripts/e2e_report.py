#!/usr/bin/env python3
"""
FRP-RS Test Runner with HTML Report Generation

Runs cargo test and/or e2e_runner.py as subprocesses, captures output,
parses results, and generates an HTML report with grouped test sections.

Usage:
    python3 scripts/e2e_report.py                        # Unit tests only, generate report
    python3 scripts/e2e_report.py --e2e                  # E2E tests only, generate report
    python3 scripts/e2e_report.py --full                 # Both unit + E2E tests, grouped report
    python3 scripts/e2e_report.py --suite basic          # Run specific suite
    python3 scripts/e2e_report.py --report-file out.html # Custom report path
    python3 scripts/e2e_report.py --open                 # Open report in browser
"""

import argparse
import os
import re
import subprocess
import sys
import webbrowser
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import List, Optional


PROJECT_ROOT = Path(__file__).parent.parent.resolve()
E2E_RUNNER = PROJECT_ROOT / "scripts" / "e2e_runner.py"


@dataclass
class TestCase:
    name: str
    status: str  # "passed" | "failed" | "ignored"
    duration: str = ""


@dataclass
class TestSuiteResult:
    passed: int = 0
    failed: int = 0
    ignored: int = 0
    measured: int = 0
    filtered_out: int = 0


@dataclass
class TestReport:
    start_time: float = 0
    end_time: float = 0
    duration: float = 0
    exit_code: int = 0
    output: str = ""
    test_cases: List[TestCase] = field(default_factory=list)
    suite_result: TestSuiteResult = field(default_factory=TestSuiteResult)
    failures: List[str] = field(default_factory=list)

    @property
    def total(self) -> int:
        return self.suite_result.passed + self.suite_result.failed + self.suite_result.ignored

    @property
    def status(self) -> str:
        return "PASSED" if self.suite_result.failed == 0 else "FAILED"


@dataclass
class TestGroup:
    label: str
    report: TestReport


# ---------------------------------------------------------------------------
# Test runners
# ---------------------------------------------------------------------------

def _run_cargo_command(cmd: List[str]) -> TestReport:
    """Run a cargo command, capture output, return a TestReport."""
    import time

    report = TestReport()
    report.start_time = time.time()

    print("Running: " + " ".join(cmd) + "\n")

    proc = subprocess.Popen(
        cmd,
        cwd=PROJECT_ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )

    output_lines: list[str] = []
    for line in proc.stdout:
        output_lines.append(line)
        print(line, end="")

    proc.wait()

    report.output = "".join(output_lines)
    report.exit_code = proc.returncode
    report.end_time = time.time()
    report.duration = report.end_time - report.start_time

    _parse_cargo_output(report)

    return report


def run_unit_tests(cargo_args: List[str]) -> TestReport:
    cmd = ["cargo", "test", "--workspace"]
    if cargo_args:
        cmd.append("--")
        cmd.extend(cargo_args)
    report = _run_cargo_command(cmd)
    report.suite_result.ignored = 0
    report.test_cases = [tc for tc in report.test_cases if tc.status != "ignored"]
    return report


def run_e2e_tests(runner_args: List[str]) -> TestReport:
    if E2E_RUNNER.exists():
        cmd = [sys.executable, str(E2E_RUNNER)] + runner_args
    else:
        cmd = ["cargo", "test", "--workspace", "--", "--ignored"] + runner_args
    report = _run_cargo_command(cmd)
    report.suite_result.ignored = 0
    report.test_cases = [tc for tc in report.test_cases if tc.status != "ignored"]
    return report


# ---------------------------------------------------------------------------
# Output parsing
# ---------------------------------------------------------------------------

_ANSI_RE = re.compile(r"\x1b\[[0-9;]*[a-zA-Z]")


def _strip_ansi(text: str) -> str:
    return _ANSI_RE.sub("", text)


def _parse_cargo_output(report: TestReport) -> None:
    clean = _strip_ansi(report.output)

    # cargo test prints per-test results in two forms:
    #   1) Single line:  test test_name ... ok          (0.001s)
    #   2) Multi-line:   test test_name ... <captured output lines>
    #                     ok  (or FAILED / ignored)
    # We track pending test names and resolve them when we hit a standalone result line.
    pending_name: Optional[str] = None
    status_map = {"ok": "passed", "FAILED": "failed", "ignored": "ignored"}

    test_start_re = re.compile(r"^test\s+(\S+)\s+\.\.\.")
    standalone_result_re = re.compile(r"^(ok|FAILED|ignored)(?:\s+\(([\d.]+s)\))?\s*$")

    for line in clean.splitlines():
        if m := test_start_re.match(line):
            # If the rest of the line after "..." directly contains the result
            rest = line[m.end():].strip()
            if rest in status_map:
                report.test_cases.append(TestCase(name=m.group(1), status=status_map[rest]))
                pending_name = None
            else:
                pending_name = m.group(1)
            continue

        if pending_name is not None:
            if m := standalone_result_re.match(line.strip()):
                report.test_cases.append(
                    TestCase(name=pending_name, status=status_map[m.group(1)], duration=m.group(2) or "")
                )
                pending_name = None

    # Accumulate ALL "test result:" summary lines (one per test binary)
    # Format: test result: ok.   5 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; ...
    summary_re = re.compile(
        r"test result:\s+\w+\.\s+"
        r"(\d+)\s+passed;\s+"
        r"(\d+)\s+failed;\s+"
        r"(\d+)\s+ignored;\s+"
        r"(\d+)\s+measured;\s+"
        r"(\d+)\s+filtered out",
    )
    for m in summary_re.finditer(clean):
        report.suite_result.passed += int(m.group(1))
        report.suite_result.failed += int(m.group(2))
        report.suite_result.ignored += int(m.group(3))
        report.suite_result.measured += int(m.group(4))
        report.suite_result.filtered_out += int(m.group(5))

    report.failures = re.findall(r"^----\s+(.*?)\s+----$", clean, re.MULTILINE)

    if report.suite_result.passed == 0 and report.suite_result.failed == 0 and report.test_cases:
        report.suite_result.passed = sum(1 for t in report.test_cases if t.status == "passed")
        report.suite_result.failed = sum(1 for t in report.test_cases if t.status == "failed")
        report.suite_result.ignored = sum(1 for t in report.test_cases if t.status == "ignored")


# ---------------------------------------------------------------------------
# HTML report generation
# ---------------------------------------------------------------------------

def generate_html_report(groups: List[TestGroup], output_file: str = "e2e-report.html") -> str:
    """Generate an HTML report from one or more TestGroups."""
    # --- Combined stats across all groups ---
    total = sum(g.report.total for g in groups)
    passed = sum(g.report.suite_result.passed for g in groups)
    failed = sum(g.report.suite_result.failed for g in groups)
    ignored = sum(g.report.suite_result.ignored for g in groups)
    duration = sum(g.report.duration for g in groups)
    combined_exit = max(g.report.exit_code for g in groups)

    passed_pct = (passed / total * 100) if total > 0 else 0
    failed_pct = (failed / total * 100) if total > 0 else 0
    ignored_pct = (ignored / total * 100) if total > 0 else 0

    status = "PASSED" if failed == 0 else "FAILED"
    status_color = "#22c55e" if failed == 0 else "#ef4444"
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    # --- Per-group sections ---
    group_sections_html = ""
    all_failures: list[str] = []
    combined_output = ""

    for grp in groups:
        gp = grp.report.suite_result.passed
        gf = grp.report.suite_result.failed
        gi = grp.report.suite_result.ignored
        gt = grp.report.total

        # Build table rows for this group
        test_rows_html = ""
        for tc in grp.report.test_cases:
            row_color = {"passed": "#22c55e", "failed": "#ef4444", "ignored": "#f59e0b"}[tc.status]
            row_label = tc.status.upper()
            test_rows_html += (
                '            <tr>\n'
                '                <td class="mono">{name}</td>\n'
                '                <td><span class="badge" style="background:{color}">{label}</span></td>\n'
                '                <td>{dur}</td>\n'
                '            </tr>\n'
            ).format(name=tc.name, color=row_color, label=row_label, dur=tc.duration)

        if not grp.report.test_cases:
            test_rows_html = '                    <tr><td colspan="3" style="color:#94a3b8">No individual test results parsed</td></tr>\n'

        group_sections_html += (
            '        <div class="section">\n'
            '            <h3>{label} ({gp} passed, {gf} failed, {gi} ignored)</h3>\n'
            '            <table>\n'
            '                <thead>\n'
            '                    <tr>\n'
            '                        <th>Name</th>\n'
            '                        <th>Status</th>\n'
            '                        <th>Duration</th>\n'
            '                    </tr>\n'
            '                </thead>\n'
            '                <tbody>\n'
            '{rows}'
            '                </tbody>\n'
            '            </table>\n'
            '        </div>\n'
        ).format(label=grp.label, gp=gp, gf=gf, gi=gi, rows=test_rows_html)

        all_failures.extend(grp.report.failures)
        if grp.report.output:
            combined_output += "--- {} ---\n".format(grp.label)
            combined_output += grp.report.output
            if not combined_output.endswith("\n"):
                combined_output += "\n"

    # --- Failures section ---
    failures_html = ""
    if all_failures:
        failure_items = "".join(
            '<div class="failure-item"><code>{}</code></div>'.format(_escape_html(f))
            for f in all_failures[:20]
        )
        failures_html = (
            '        <div class="section">\n'
            '            <h3 style="color:#ef4444">Failures</h3>\n'
            '            {items}\n'
            '        </div>\n'
        ).format(items=failure_items)

    # --- Raw output ---
    raw_output_escaped = _escape_html(_tail(combined_output, 100))

    # --- CSS ---
    css = """
        * { margin: 0; padding: 0; box-sizing: border-box; }
        body {
            font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
            background: #0f172a;
            color: #e2e8f0;
            min-height: 100vh;
            padding: 2rem;
        }
        .container { max-width: 1200px; margin: 0 auto; }
        h1 { font-size: 1.875rem; margin-bottom: 0.25rem; }
        .subtitle { color: #94a3b8; margin-bottom: 2rem; font-size: 0.9rem; }

        .summary {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
            gap: 1rem;
            margin-bottom: 2rem;
        }
        .card {
            background: #1e293b;
            border-radius: 0.75rem;
            padding: 1.25rem;
            border: 1px solid #334155;
        }
        .card-label { color: #94a3b8; font-size: 0.8rem; margin-bottom: 0.5rem; text-transform: uppercase; letter-spacing: 0.05em; }
        .card-value { font-size: 1.75rem; font-weight: 700; }
        .passed .card-value { color: #22c55e; }
        .failed .card-value { color: #ef4444; }
        .ignored .card-value { color: #f59e0b; }
        .status-badge {
            display: inline-block;
            padding: 0.4rem 1rem;
            border-radius: 0.5rem;
            background: STATUS_BG;
            color: white;
            font-weight: 700;
            font-size: 1rem;
        }

        /* progress bar */
        .progress-wrap {
            background: #1e293b;
            border-radius: 0.5rem;
            overflow: hidden;
            height: 8px;
            margin-top: 0.75rem;
            display: flex;
        }
        .progress-passed { background: #22c55e; height: 100%; }
        .progress-failed { background: #ef4444; height: 100%; }
        .progress-ignored { background: #f59e0b; height: 100%; }

        .section {
            background: #1e293b;
            border-radius: 0.75rem;
            padding: 1.25rem;
            border: 1px solid #334155;
            margin-bottom: 1.5rem;
        }
        .section h3 { margin-bottom: 1rem; font-size: 1.1rem; }

        /* test table */
        table { width: 100%; border-collapse: collapse; }
        th {
            text-align: left;
            padding: 0.5rem 0.75rem;
            border-bottom: 2px solid #334155;
            color: #94a3b8;
            font-size: 0.8rem;
            text-transform: uppercase;
            letter-spacing: 0.05em;
        }
        td { padding: 0.5rem 0.75rem; border-bottom: 1px solid #1e293b; }
        tr:hover { background: #1e293b; }
        .mono { font-family: 'SF Mono', 'Fira Code', 'Cascadia Code', monospace; font-size: 0.85rem; }
        .badge {
            display: inline-block;
            padding: 0.15rem 0.5rem;
            border-radius: 0.25rem;
            color: white;
            font-size: 0.75rem;
            font-weight: 600;
        }

        .failure-item {
            padding: 0.5rem 0.75rem;
            border-left: 3px solid #ef4444;
            background: #151f2e;
            margin-bottom: 0.5rem;
            border-radius: 0 0.25rem 0.25rem 0;
        }
        .failure-item code { font-size: 0.85rem; }

        .footer {
            text-align: center;
            color: #475569;
            font-size: 0.8rem;
            margin-top: 2rem;
        }
""".replace("STATUS_BG", status_color)

    # --- Summary cards ---
    summary_html = (
        '        <div class="summary">\n'
        '            <div class="card">\n'
        '                <div class="card-label">Status</div>\n'
        '                <span class="status-badge">{status}</span>\n'
        '            </div>\n'
        '            <div class="card">\n'
        '                <div class="card-label">Total</div>\n'
        '                <div class="card-value">{total}</div>\n'
        '            </div>\n'
        '            <div class="card passed">\n'
        '                <div class="card-label">Passed</div>\n'
        '                <div class="card-value">{passed}</div>\n'
        '            </div>\n'
        '            <div class="card failed">\n'
        '                <div class="card-label">Failed</div>\n'
        '                <div class="card-value">{failed}</div>\n'
        '            </div>\n'
        '            <div class="card ignored">\n'
        '                <div class="card-label">Ignored</div>\n'
        '                <div class="card-value">{ignored}</div>\n'
        '            </div>\n'
        '            <div class="card">\n'
        '                <div class="card-label">Duration</div>\n'
        '                <div class="card-value">{dur:.1f}s</div>\n'
        '            </div>\n'
        '        </div>\n'
    ).format(status=status, total=total, passed=passed, failed=failed, ignored=ignored, dur=duration)

    progress_html = (
        '        <div class="progress-wrap">\n'
        '            <div class="progress-passed" style="width:{pp:.1f}%"></div>\n'
        '            <div class="progress-failed" style="width:{fp:.1f}%"></div>\n'
        '            <div class="progress-ignored" style="width:{ip:.1f}%"></div>\n'
        '        </div>\n'
    ).format(pp=passed_pct, fp=failed_pct, ip=ignored_pct)

    raw_section_html = (
        '        <div class="section">\n'
        '            <h3>Raw Output (last 100 lines)</h3>\n'
        '            <pre class="mono" style="max-height:400px;overflow:auto;background:#0f172a;padding:1rem;border-radius:0.5rem;font-size:0.8rem;line-height:1.5;">{raw}</pre>\n'
        '        </div>\n'
    ).format(raw=raw_output_escaped)

    footer_html = (
        '        <div class="footer">\n'
        '            FRP-RS Test Report &middot; {ts}\n'
        '        </div>\n'
    ).format(ts=timestamp)

    # --- Assemble full page ---
    html = '<!DOCTYPE html>\n<html lang="en">\n<head>\n'
    html += '    <meta charset="UTF-8">\n'
    html += '    <meta name="viewport" content="width=device-width, initial-scale=1.0">\n'
    html += '    <title>FRP-RS Test Report</title>\n'
    html += '    <style>\n'
    html += css
    html += '    </style>\n'
    html += '</head>\n<body>\n'
    html += '    <div class="container">\n'
    html += '        <h1>FRP-RS Test Report</h1>\n'
    html += '        <p class="subtitle">Generated: {ts} &middot; Duration: {dur:.1f}s</p>\n'.format(ts=timestamp, dur=duration)
    html += '\n'
    html += summary_html
    html += '\n'
    html += progress_html
    html += '\n'
    html += failures_html
    html += '\n'
    html += group_sections_html
    html += '\n'
    html += raw_section_html
    html += '\n'
    html += footer_html
    html += '    </div>\n'
    html += '</body>\n</html>'

    output_path = Path(output_file)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(html, encoding="utf-8")

    abs_path = output_path.resolve()
    print("\nHTML Report: file://{}".format(abs_path))
    return str(abs_path)


def _escape_html(text: str) -> str:
    return (
        text.replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
    )


def _tail(text: str, n: int) -> str:
    lines = text.splitlines()
    return "\n".join(lines[-n:])


# ---------------------------------------------------------------------------
# CLI helpers
# ---------------------------------------------------------------------------

def build_runner_args(args) -> List[str]:
    """Build args for e2e_runner.py."""
    runner_args: List[str] = []

    if args.test:
        runner_args.extend(["--test", args.test])
    if args.suite:
        runner_args.extend(["--suite", args.suite])
    if args.package:
        runner_args.extend(["--package", args.package])
    if args.release:
        runner_args.append("--release")
    if args.parallel:
        runner_args.extend(["--parallel", str(args.parallel)])
    if args.debug:
        runner_args.append("--debug")
    if args.nocapture:
        runner_args.append("--nocapture")
    if args.show_output:
        runner_args.append("--show-output")
    if args.dry_run:
        runner_args.append("--dry-run")

    return runner_args


def build_cargo_test_args(args) -> List[str]:
    """Build extra args that cargo test understands (goes after --)."""
    cargo_args: List[str] = []
    if args.parallel and args.parallel != 1:
        cargo_args.extend(["--test-threads", str(args.parallel)])
    if args.nocapture:
        cargo_args.append("--nocapture")
    if args.show_output:
        cargo_args.append("--show-output")
    return cargo_args


def main():
    parser = argparse.ArgumentParser(
        description="FRP-RS Test Runner with HTML Report",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  %(prog)s                           # Run unit tests, generate report
  %(prog)s --e2e                     # Run E2E (ignored) tests
  %(prog)s --full                    # Run both unit + E2E tests, grouped report
  %(prog)s --suite e2e_proxy         # Run specific test suite
  %(prog)s --report-file out.html    # Custom report output path
  %(prog)s --open                    # Open report in browser after generation
  %(prog)s --dry-run                 # Show command without running
""",
    )

    parser.add_argument("--test", "-t", help="Specific test to run")
    parser.add_argument("--suite", "-s", help="Test suite / test file to run")
    parser.add_argument("--package", "-p", help="Specific package to test")
    parser.add_argument("--e2e", "-e", action="store_true", help="Run E2E tests (includes ignored)")
    parser.add_argument("--full", "-f", action="store_true", help="Run both unit tests and E2E tests, grouped report")
    parser.add_argument("--release", "-r", action="store_true", help="Build with release mode")
    parser.add_argument("--parallel", type=int, default=1, help="Number of parallel test threads")
    parser.add_argument("--debug", action="store_true", help="Enable debug mode")
    parser.add_argument("--nocapture", action="store_true", help="Don't capture test output")
    parser.add_argument("--show-output", action="store_true", help="Show test output")
    parser.add_argument("--dry-run", action="store_true", help="Show command without running")

    parser.add_argument(
        "--report-file",
        default="e2e-report.html",
        help="HTML report output path (default: e2e-report.html)",
    )
    parser.add_argument(
        "--open",
        action="store_true",
        help="Open report in browser after generation",
    )

    args = parser.parse_args()

    runner_args = build_runner_args(args)
    cargo_args = build_cargo_test_args(args)
    groups: List[TestGroup] = []
    combined_exit = 0

    if args.full:
        print("=" * 60)
        print("  Running Unit Tests")
        print("=" * 60)
        unit_report = run_unit_tests(cargo_args)
        groups.append(TestGroup(label="Unit Tests", report=unit_report))
        combined_exit = max(combined_exit, unit_report.exit_code)

        print("\n" + "=" * 60)
        print("  Running E2E Tests")
        print("=" * 60)
        e2e_report = run_e2e_tests(runner_args + ["--e2e"])
        groups.append(TestGroup(label="E2E Tests", report=e2e_report))
        combined_exit = max(combined_exit, e2e_report.exit_code)
    elif args.e2e:
        e2e_report = run_e2e_tests(runner_args + ["--e2e"])
        groups.append(TestGroup(label="E2E Tests", report=e2e_report))
        combined_exit = e2e_report.exit_code
    else:
        unit_report = run_unit_tests(cargo_args)
        groups.append(TestGroup(label="Unit Tests", report=unit_report))
        combined_exit = unit_report.exit_code

    report_path = generate_html_report(groups, args.report_file)

    if args.open:
        webbrowser.open("file://{}".format(report_path))

    return combined_exit


if __name__ == "__main__":
    sys.exit(main())
