#!/usr/bin/env python3
"""
FRP-RS E2E Test Runner with HTML Report Generation

Runs e2e_runner.py as a subprocess, captures cargo test output,
parses results, and generates an HTML report.

Usage:
    python3 scripts/e2e_report.py                        # Run all tests, generate report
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


def run_e2e_tests(extra_args: List[str]) -> TestReport:
    import time

    cmd = [sys.executable, str(E2E_RUNNER)] + extra_args

    report = TestReport()
    report.start_time = time.time()

    print(f"Running: {' '.join(cmd)}\n")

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


def generate_html_report(report: TestReport, output_file: str = "e2e-report.html") -> str:
    total = report.total
    passed = report.suite_result.passed
    failed = report.suite_result.failed
    ignored = report.suite_result.ignored
    duration = report.duration

    passed_pct = (passed / total * 100) if total > 0 else 0
    failed_pct = (failed / total * 100) if total > 0 else 0
    ignored_pct = (ignored / total * 100) if total > 0 else 0

    status = report.status
    status_color = "#22c55e" if failed == 0 else "#ef4444"
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    # --- test case rows ---
    test_rows_html = ""
    for tc in report.test_cases:
        row_color = {"passed": "#22c55e", "failed": "#ef4444", "ignored": "#f59e0b"}[tc.status]
        row_label = tc.status.upper()
        test_rows_html += f"""
            <tr>
                <td class="mono">{tc.name}</td>
                <td><span class="badge" style="background:{row_color}">{row_label}</span></td>
                <td>{tc.duration}</td>
            </tr>"""

    failures_html = ""
    if report.failures:
        failure_items = "".join(
            f'<div class="failure-item"><code>{f}</code></div>'
            for f in report.failures[:20]
        )
        failures_html = f"""
        <div class="section">
            <h3 style="color:#ef4444">Failures</h3>
            {failure_items}
        </div>"""

    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>FRP-RS E2E Test Report</title>
    <style>
        * {{ margin: 0; padding: 0; box-sizing: border-box; }}
        body {{
            font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
            background: #0f172a;
            color: #e2e8f0;
            min-height: 100vh;
            padding: 2rem;
        }}
        .container {{ max-width: 1200px; margin: 0 auto; }}
        h1 {{ font-size: 1.875rem; margin-bottom: 0.25rem; }}
        .subtitle {{ color: #94a3b8; margin-bottom: 2rem; font-size: 0.9rem; }}

        .summary {{
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
            gap: 1rem;
            margin-bottom: 2rem;
        }}
        .card {{
            background: #1e293b;
            border-radius: 0.75rem;
            padding: 1.25rem;
            border: 1px solid #334155;
        }}
        .card-label {{ color: #94a3b8; font-size: 0.8rem; margin-bottom: 0.5rem; text-transform: uppercase; letter-spacing: 0.05em; }}
        .card-value {{ font-size: 1.75rem; font-weight: 700; }}
        .passed .card-value {{ color: #22c55e; }}
        .failed .card-value {{ color: #ef4444; }}
        .ignored .card-value {{ color: #f59e0b; }}
        .status-badge {{
            display: inline-block;
            padding: 0.4rem 1rem;
            border-radius: 0.5rem;
            background: {status_color};
            color: white;
            font-weight: 700;
            font-size: 1rem;
        }}

        /* progress bar */
        .progress-wrap {{
            background: #1e293b;
            border-radius: 0.5rem;
            overflow: hidden;
            height: 8px;
            margin-top: 0.75rem;
            display: flex;
        }}
        .progress-passed {{ background: #22c55e; height: 100%; }}
        .progress-failed {{ background: #ef4444; height: 100%; }}
        .progress-ignored {{ background: #f59e0b; height: 100%; }}

        .section {{
            background: #1e293b;
            border-radius: 0.75rem;
            padding: 1.25rem;
            border: 1px solid #334155;
            margin-bottom: 1.5rem;
        }}
        .section h3 {{ margin-bottom: 1rem; font-size: 1.1rem; }}

        /* test table */
        table {{ width: 100%; border-collapse: collapse; }}
        th {{
            text-align: left;
            padding: 0.5rem 0.75rem;
            border-bottom: 2px solid #334155;
            color: #94a3b8;
            font-size: 0.8rem;
            text-transform: uppercase;
            letter-spacing: 0.05em;
        }}
        td {{ padding: 0.5rem 0.75rem; border-bottom: 1px solid #1e293b; }}
        tr:hover {{ background: #1e293b; }}
        .mono {{ font-family: 'SF Mono', 'Fira Code', 'Cascadia Code', monospace; font-size: 0.85rem; }}
        .badge {{
            display: inline-block;
            padding: 0.15rem 0.5rem;
            border-radius: 0.25rem;
            color: white;
            font-size: 0.75rem;
            font-weight: 600;
        }}

        .failure-item {{
            padding: 0.5rem 0.75rem;
            border-left: 3px solid #ef4444;
            background: #151f2e;
            margin-bottom: 0.5rem;
            border-radius: 0 0.25rem 0.25rem 0;
        }}
        .failure-item code {{ font-size: 0.85rem; }}

        .footer {{
            text-align: center;
            color: #475569;
            font-size: 0.8rem;
            margin-top: 2rem;
        }}
    </style>
</head>
<body>
    <div class="container">
        <h1>FRP-RS E2E Test Report</h1>
        <p class="subtitle">Generated: {timestamp} &middot; Duration: {duration:.1f}s</p>

        <div class="summary">
            <div class="card">
                <div class="card-label">Status</div>
                <span class="status-badge">{status}</span>
            </div>
            <div class="card">
                <div class="card-label">Total</div>
                <div class="card-value">{total}</div>
            </div>
            <div class="card passed">
                <div class="card-label">Passed</div>
                <div class="card-value">{passed}</div>
            </div>
            <div class="card failed">
                <div class="card-label">Failed</div>
                <div class="card-value">{failed}</div>
            </div>
            <div class="card ignored">
                <div class="card-label">Ignored</div>
                <div class="card-value">{ignored}</div>
            </div>
            <div class="card">
                <div class="card-label">Duration</div>
                <div class="card-value">{duration:.1f}s</div>
            </div>
        </div>

        <div class="progress-wrap">
            <div class="progress-passed" style="width:{passed_pct:.1f}%"></div>
            <div class="progress-failed" style="width:{failed_pct:.1f}%"></div>
            <div class="progress-ignored" style="width:{ignored_pct:.1f}%"></div>
        </div>

        {failures_html}

        <div class="section">
            <h3>Test Cases ({len(report.test_cases)})</h3>
            <table>
                <thead>
                    <tr>
                        <th>Name</th>
                        <th>Status</th>
                        <th>Duration</th>
                    </tr>
                </thead>
                <tbody>
                    {test_rows_html if report.test_cases else '<tr><td colspan="3" style="color:#94a3b8">No individual test results parsed</td></tr>'}
                </tbody>
            </table>
        </div>

        <div class="section">
            <h3>Raw Output (last 100 lines)</h3>
            <pre class="mono" style="max-height:400px;overflow:auto;background:#0f172a;padding:1rem;border-radius:0.5rem;font-size:0.8rem;line-height:1.5;">{_escape_html(_tail(report.output, 100))}</pre>
        </div>

        <div class="footer">
            FRP-RS E2E Report &middot; {timestamp}
        </div>
    </div>
</body>
</html>"""

    output_path = Path(output_file)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(html, encoding="utf-8")

    abs_path = output_path.resolve()
    print(f"\nHTML Report: file://{abs_path}")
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


def build_runner_args(args) -> List[str]:
    runner_args: List[str] = []

    if args.test:
        runner_args.extend(["--test", args.test])
    if args.suite:
        runner_args.extend(["--suite", args.suite])
    if args.package:
        runner_args.extend(["--package", args.package])
    if args.e2e:
        runner_args.append("--e2e")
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


def main():
    parser = argparse.ArgumentParser(
        description="FRP-RS E2E Test Runner with HTML Report",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  %(prog)s                           # Run all tests, generate report
  %(prog)s --e2e                     # Run E2E (ignored) tests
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
    report = run_e2e_tests(runner_args)
    report_path = generate_html_report(report, args.report_file)

    if args.open:
        webbrowser.open(f"file://{report_path}")

    return report.exit_code


if __name__ == "__main__":
    sys.exit(main())
