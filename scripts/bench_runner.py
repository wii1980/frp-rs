#!/usr/bin/env python3
"""FRP-RS Benchmark Runner Script

Runs stress tests and performance benchmarks for frp-rs with optional
Go comparison data generation.

Usage:
    python3 scripts/bench_runner.py                          # Run all benchmarks
    python3 scripts/bench_runner.py --suite stress           # Run stress tests only
    python3 scripts/bench_runner.py --suite perf             # Run perf comparison tests
    python3 scripts/bench_runner.py --test bench_stress_tcp  # Run specific test
    python3 scripts/bench_runner.py --no-go                  # Skip Go comparison tests
    python3 scripts/bench_runner.py --output results.json    # Save JSON results to file
"""

import argparse
import json
import math
import os
import re
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional


PROJECT_ROOT = Path(__file__).parent.parent.resolve()

SUITES = {
    "stress": [
        "bench_stress_tcp_throughput_1mb",
        "bench_stress_tcp_throughput_10mb",
        "bench_stress_tcp_throughput_100mb",
        "bench_stress_tcp_multiconn_100",
        "bench_stress_tcp_multiconn_500",
        "bench_stress_udp_throughput",
        "bench_stress_udp_packet_loss_1000",
        "bench_stress_udp_packet_loss_5000",
        "bench_stress_udp_concurrent_streams",
        "bench_stress_conn_scaling_10",
        "bench_stress_conn_scaling_100",
        "bench_stress_conn_scaling_500",
        "bench_stress_conn_scaling_1000",
        "bench_stress_conn_establishment_rate",
        "bench_stress_sustained_30s",
        "bench_stress_sustained_60s",
        "bench_stress_reconnection",
        "bench_stress_yamux_scaling_100",
        "bench_stress_yamux_scaling_500",
    ],
    "perf": [
        "bench_perf_tcp_throughput_rust_10mb",
        "bench_perf_tcp_throughput_go_10mb",
        "bench_perf_tcp_throughput_rust_100mb",
        "bench_perf_tcp_throughput_go_100mb",
        "bench_perf_udp_throughput_rust",
        "bench_perf_udp_throughput_go",
        "bench_perf_concurrent_rust_100",
        "bench_perf_concurrent_go_100",
        "bench_perf_concurrent_rust_500",
        "bench_perf_concurrent_go_500",
        "bench_perf_concurrent_rust_1000",
        "bench_perf_concurrent_go_1000",
        "bench_perf_latency_rust_100",
        "bench_perf_latency_go_100",
        "bench_perf_yamux_throughput_rust",
        "bench_perf_yamux_throughput_go",
        "bench_perf_yamux_concurrent_rust",
        "bench_perf_yamux_concurrent_go",
        "bench_perf_tls_throughput_rust",
        "bench_perf_tls_throughput_go",
        "bench_perf_tls_handshake_latency_rust",
        "bench_perf_tls_handshake_latency_go",
        "bench_perf_encryption_rust",
        "bench_perf_encryption_go",
        "bench_perf_compression_rust",
        "bench_perf_compression_go",
        "bench_perf_encrypt_compress_rust",
        "bench_perf_encrypt_compress_go",
    ],
    "stress-tcp": [
        "bench_stress_tcp_throughput_1mb",
        "bench_stress_tcp_throughput_10mb",
        "bench_stress_tcp_throughput_100mb",
        "bench_stress_tcp_multiconn_100",
        "bench_stress_tcp_multiconn_500",
    ],
    "stress-udp": [
        "bench_stress_udp_throughput",
        "bench_stress_udp_packet_loss_1000",
        "bench_stress_udp_packet_loss_5000",
        "bench_stress_udp_concurrent_streams",
    ],
    "stress-conn": [
        "bench_stress_conn_scaling_10",
        "bench_stress_conn_scaling_100",
        "bench_stress_conn_scaling_500",
        "bench_stress_conn_scaling_1000",
        "bench_stress_conn_establishment_rate",
    ],
    "stress-sustained": [
        "bench_stress_sustained_30s",
        "bench_stress_sustained_60s",
        "bench_stress_reconnection",
        "bench_stress_yamux_scaling_100",
        "bench_stress_yamux_scaling_500",
    ],
    "perf-tcp": [
        "bench_perf_tcp_throughput_rust_10mb",
        "bench_perf_tcp_throughput_go_10mb",
        "bench_perf_tcp_throughput_rust_100mb",
        "bench_perf_tcp_throughput_go_100mb",
    ],
    "perf-udp": [
        "bench_perf_udp_throughput_rust",
        "bench_perf_udp_throughput_go",
    ],
    "perf-concurrent": [
        "bench_perf_concurrent_rust_100",
        "bench_perf_concurrent_go_100",
        "bench_perf_concurrent_rust_500",
        "bench_perf_concurrent_go_500",
        "bench_perf_concurrent_rust_1000",
        "bench_perf_concurrent_go_1000",
    ],
    "perf-latency": [
        "bench_perf_latency_rust_100",
        "bench_perf_latency_go_100",
    ],
    "perf-yamux": [
        "bench_perf_yamux_throughput_rust",
        "bench_perf_yamux_throughput_go",
        "bench_perf_yamux_concurrent_rust",
        "bench_perf_yamux_concurrent_go",
        "bench_perf_yamux_concurrent_throughput_rust",
    ],
    "perf-tls": [
        "bench_perf_tls_throughput_rust",
        "bench_perf_tls_throughput_go",
        "bench_perf_tls_handshake_latency_rust",
        "bench_perf_tls_handshake_latency_go",
    ],
    "perf-encryption": [
        "bench_perf_encryption_rust",
        "bench_perf_encryption_go",
        "bench_perf_compression_rust",
        "bench_perf_compression_go",
        "bench_perf_encrypt_compress_rust",
        "bench_perf_encrypt_compress_go",
    ],
}


@dataclass
class BenchConfig:
    suite: Optional[str] = None
    test: Optional[str] = None
    no_go: bool = False
    output: Optional[str] = None
    timeout: int = 600
    parallel: int = 1
    runs: int = 3
    nocapture: bool = False
    dry_run: bool = False
    build_only: bool = False
    charts: bool = False


@dataclass
class AggMetrics:
    """Aggregated statistics for a single metric across multiple runs."""
    values: list[float] = field(default_factory=list)
    mean: float = 0.0
    min: float = 0.0
    max: float = 0.0
    stddev: float = 0.0

    @staticmethod
    def compute(values: list[float]) -> "AggMetrics":
        n = len(values)
        if n == 0:
            return AggMetrics()
        mean = sum(values) / n
        variance = sum((v - mean) ** 2 for v in values) / n
        stddev = math.sqrt(variance)
        return AggMetrics(
            values=values,
            mean=mean,
            min=min(values),
            max=max(values),
            stddev=stddev,
        )


@dataclass
class BenchResult:
    name: str
    passed: bool = False
    duration: float = 0.0
    json_data: list = field(default_factory=list)
    output: str = ""
    iterations: list["BenchResult"] = field(default_factory=list)
    agg_metrics: dict[str, AggMetrics] = field(default_factory=dict)

    @staticmethod
    def aggregate(name: str, results: list["BenchResult"]) -> "BenchResult":
        """Aggregate multiple per-iteration results into a single summary."""
        passed_count = sum(1 for r in results if r.passed)
        # Extract all metrics from json_data across iterations and aggregate
        all_metric_values: dict[str, list[float]] = {}
        for r in results:
            for item in r.json_data:
                for key in [
                    "throughput_mbps", "rate_per_sec", "connections_per_sec",
                    "mean_us", "latency_ms", "packet_loss_percent",
                ]:
                    if key in item:
                        all_metric_values.setdefault(key, []).append(float(item[key]))

        agg_metrics = {}
        for key, values in all_metric_values.items():
            agg_metrics[key] = AggMetrics.compute(values)

        return BenchResult(
            name=name,
            passed=passed_count > 0,
            duration=sum(r.duration for r in results),
            json_data=[r.json_data[0] for r in results if r.json_data],  # first json per iteration
            iterations=results,
            agg_metrics=agg_metrics,
        )


class BenchRunner:
    def __init__(self, config: BenchConfig):
        self.config = config
        self.results: list[BenchResult] = []

    def get_tests(self) -> list[str]:
        if self.config.test:
            return [self.config.test]
        if self.config.suite:
            if self.config.suite in SUITES:
                tests = SUITES[self.config.suite]
            else:
                print(f"Unknown suite: {self.config.suite}")
                print(f"Available: {', '.join(SUITES.keys())}")
                sys.exit(1)
        else:
            tests = SUITES["stress"] + SUITES["perf"]
        if self.config.no_go:
            tests = [t for t in tests if "_go_" not in t and not t.endswith("_go")]
        return tests

    def ensure_built(self) -> bool:
        print("Building frps/frpc binaries (--release)...")
        result = subprocess.run(
            ["cargo", "build", "--release", "--bin", "frps", "--bin", "frpc"],
            cwd=PROJECT_ROOT,
            capture_output=True,
            text=True,
        )
        if result.returncode != 0:
            print(f"Build failed:\n{result.stderr}")
            return False
        print("Build successful.")
        return True

    def run_single(self, test_name: str) -> BenchResult:
        args = [
            "cargo", "test", "--test", "bench", "--release",
            "--", "--ignored", "--test-threads", str(self.config.parallel),
            "--nocapture",
        ]
        args.append(test_name)

        print(f"\n{'='*60}")
        print(f"  Running: {test_name}")
        print(f"{'='*60}")

        start = time.time()
        try:
            result = subprocess.run(
                args,
                cwd=PROJECT_ROOT,
                capture_output=True,
                text=True,
                timeout=self.config.timeout,
            )
            elapsed = time.time() - start
            output = result.stdout + result.stderr

            bench_result = BenchResult(
                name=test_name,
                passed=result.returncode == 0,
                duration=elapsed,
                output=output,
            )

            for line in output.split("\n"):
                idx = line.find("BENCH_JSON:")
                if idx >= 0:
                    try:
                        data = json.loads(line[idx + len("BENCH_JSON:"):])
                        bench_result.json_data.append(data)
                    except json.JSONDecodeError:
                        pass

        except subprocess.TimeoutExpired:
            elapsed = time.time() - start
            bench_result = BenchResult(
                name=test_name,
                passed=False,
                duration=elapsed,
                output=f"TIMEOUT after {self.config.timeout}s",
            )
        except Exception as e:
            elapsed = time.time() - start
            bench_result = BenchResult(
                name=test_name,
                passed=False,
                duration=elapsed,
                output=str(e),
            )

        status = "PASS" if bench_result.passed else "FAIL"
        print(f"  [{status}] {test_name} ({bench_result.duration:.1f}s)")
        return bench_result

    def run(self) -> int:
        print("=" * 60)
        print("  FRP-RS Benchmark Runner")
        print("=" * 60)
        print(f"  Project: {PROJECT_ROOT}")

        if not self.ensure_built():
            return 1

        if self.config.build_only:
            print("Build-only mode requested. Exiting.")
            return 0

        tests = self.get_tests()
        print(f"  Tests: {len(tests)}")
        print(f"  Suite: {self.config.suite or 'all'}")
        print(f"  Skip Go: {self.config.no_go}")
        print(f"  Parallel: {self.config.parallel}")
        print(f"  Runs per test: {self.config.runs}")
        print("=" * 60)

        if self.config.dry_run:
            print("\nTests to run:")
            for t in tests:
                print(f"  - {t}")
            return 0

        start_time = time.time()
        for test_name in tests:
            if self.config.runs > 1:
                iterations: list[BenchResult] = []
                for run_idx in range(1, self.config.runs + 1):
                    print(f"\n  --- Run {run_idx}/{self.config.runs} ---")
                    result = self.run_single(test_name)
                    iterations.append(result)
                result = BenchResult.aggregate(test_name, iterations)
                self.results.append(result)
            else:
                result = self.run_single(test_name)
                self.results.append(result)
        total_elapsed = time.time() - start_time

        self.print_summary(total_elapsed)

        if self.config.output:
            self.save_results()

        failed = sum(1 for r in self.results if not r.passed)
        return 1 if failed > 0 else 0

    def print_summary(self, total_elapsed: float):
        passed = sum(1 for r in self.results if r.passed)
        failed = len(self.results) - passed

        print(f"\n{'='*60}")
        print("  BENCHMARK SUMMARY")
        print(f"{'='*60}")
        print(f"  Total: {len(self.results)}  Passed: {passed}  Failed: {failed}")
        print(f"  Total time: {total_elapsed:.1f}s")
        print(f"{'─'*60}")

        all_json = []
        for r in self.results:
            status = "PASS" if r.passed else "FAIL"
            if r.agg_metrics:
                metric_strs = []
                for key in ["throughput_mbps", "rate_per_sec", "connections_per_sec",
                            "mean_us", "latency_ms", "packet_loss_percent"]:
                    am = r.agg_metrics.get(key)
                    if am is not None and len(am.values) > 1:
                        metric_strs.append(f"{key}={am.mean:.2f}±{am.stddev:.2f}")
                    elif am is not None:
                        metric_strs.append(f"{key}={am.mean:.2f}")
                if metric_strs:
                    print(f"  [{status}] {r.name:.<50} {', '.join(metric_strs)}")
                else:
                    print(f"  [{status}] {r.name:.<50} {r.duration:.1f}s  ({len(r.iterations or [])} runs)")
            else:
                print(f"  [{status}] {r.name:.<50} {r.duration:.1f}s")
            all_json.extend(r.json_data)

        print(f"{'='*60}")

        if all_json:
            print("\n  Comparison Results:")
            print(f"  {'─'*56}")

            rust_results = {}
            go_results = {}
            for item in all_json:
                impl = item.get("implementation", "unknown")
                bench = item.get("benchmark", "unknown")
                if impl == "rust":
                    rust_results.setdefault(bench, []).append(item)
                elif impl == "go":
                    go_results.setdefault(bench, []).append(item)

            # Metrics where lower values are better
            LOWER_IS_BETTER = {"mean_us", "latency_ms", "packet_loss_percent"}

            def primary_metric(data_list):
                merged = {}
                for d in data_list:
                    merged.update(d)
                for key in ["throughput_mbps", "rate_per_sec", "connections_per_sec",
                            "mean_us", "latency_ms", "packet_loss_percent"]:
                    if key in merged:
                        return merged[key], key
                return 0.0, "unknown"

            def normalize_bench(name):
                return name.replace("_rust_", "_").replace("_go_", "_").removesuffix("_rust").removesuffix("_go")

            norm_map = {}
            for bench in set(list(rust_results.keys()) + list(go_results.keys())):
                key = normalize_bench(bench)
                norm_map.setdefault(key, {"rust": [], "go": []})
                if bench in rust_results:
                    norm_map[key]["rust"].extend(rust_results[bench])
                if bench in go_results:
                    norm_map[key]["go"].extend(go_results[bench])

            for bench in sorted(norm_map.keys()):
                rd = norm_map[bench]["rust"]
                gd = norm_map[bench]["go"]

                if rd and gd:
                    r_val, r_unit = primary_metric(rd)
                    g_val, g_unit = primary_metric(gd)
                    unit_hint = f"({r_unit})" if r_unit != "throughput_mbps" else ""
                    if g_val > 0:
                        delta = (r_val - g_val) / g_val * 100
                        sign = "+" if delta >= 0 else ""
                        lower_better = r_unit in LOWER_IS_BETTER
                        rust_wins = (delta < 0) == lower_better
                        better_sign = "↑" if rust_wins else "↓"
                        print(f"  {bench + ' ' + unit_hint:.<50} Rust: {r_val:>10.2f}  Go: {g_val:>10.2f}  ({sign}{delta:.1f}%) {better_sign}")
                    else:
                        print(f"  {bench + ' ' + unit_hint:.<50} Rust: {r_val:>10.2f}  Go: {g_val:>10.2f}")
                elif rd:
                    r_val, r_unit = primary_metric(rd)
                    unit_hint = f"({r_unit})" if r_unit != "throughput_mbps" else ""
                    print(f"  {bench + ' ' + unit_hint:.<50} Rust: {r_val:>10.2f}  Go: N/A")
                elif gd:
                    g_val, g_unit = primary_metric(gd)
                    unit_hint = f"({g_unit})" if g_unit != "throughput_mbps" else ""
                    print(f"  {bench + ' ' + unit_hint:.<50} Rust: N/A  Go: {g_val:>10.2f}")

            print(f"  {'─'*56}")

    def save_results(self):
        output = {
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S"),
            "total_duration": sum(r.duration for r in self.results),
            "total_tests": len(self.results),
            "passed": sum(1 for r in self.results if r.passed),
            "failed": sum(1 for r in self.results if not r.passed),
            "results": [],
        }

        for r in self.results:
            entry: dict = {
                "name": r.name,
                "passed": r.passed,
                "duration": r.duration,
                "metrics": r.json_data,
            }
            if r.iterations:
                entry["iterations"] = [
                    {
                        "passed": it.passed,
                        "duration": it.duration,
                        "metrics": it.json_data,
                    }
                    for it in r.iterations
                ]
            if r.agg_metrics:
                entry["aggregate_metrics"] = {
                    key: {
                        "mean": am.mean,
                        "min": am.min,
                        "max": am.max,
                        "stddev": am.stddev,
                        "values": am.values,
                    }
                    for key, am in r.agg_metrics.items()
                }
            output["results"].append(entry)

        output_path = Path(self.config.output)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        with open(output_path, "w") as f:
            json.dump(output, f, indent=2)
        print(f"\n  Results saved to: {output_path}")

        if self.config.suite is None and self.config.test is None:
            ts = time.strftime("%Y%m%d_%H%M%S")
            history_dir = PROJECT_ROOT / ".bench-results" / "history"
            history_dir.mkdir(parents=True, exist_ok=True)
            history_file = history_dir / f"bench-full-{ts}.json"
            with open(history_file, "w") as f:
                json.dump(output, f, indent=2)
            print(f"  History saved to: {history_file}")


def list_suites():
    print("\nAvailable benchmark suites:")
    print("-" * 40)
    for name, tests in SUITES.items():
        print(f"  {name:.<20} ({len(tests)} tests)")
    print()


def main():
    parser = argparse.ArgumentParser(
        description="FRP-RS Benchmark Runner",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--suite", "-s", help="Benchmark suite to run")
    parser.add_argument("--test", "-t", help="Specific test to run")
    parser.add_argument("--no-go", action="store_true", help="Skip Go comparison tests")
    parser.add_argument("--output", "-o", help="Save JSON results to file")
    parser.add_argument("--timeout", type=int, default=600, help="Per-test timeout in seconds")
    parser.add_argument("--parallel", type=int, default=1, help="Parallel test threads")
    parser.add_argument("--nocapture", action="store_true", help="Don't capture test output")
    parser.add_argument("--dry-run", action="store_true", help="Show tests without running")
    parser.add_argument("--build-only", action="store_true", help="Only build binaries")
    parser.add_argument("--list-suites", action="store_true", help="List available suites")
    parser.add_argument("--runs", "-r", type=int, default=3, help="Number of iterations per test (default: 3)")
    parser.add_argument("--charts", action="store_true", help="Generate charts after running (requires --output)")

    args = parser.parse_args()

    if args.list_suites:
        list_suites()
        return 0

    output_file = args.output or ".bench-results/bench-results.json"

    config = BenchConfig(
        suite=args.suite,
        test=args.test,
        no_go=args.no_go,
        output=output_file,
        timeout=args.timeout,
        parallel=args.parallel,
        runs=args.runs,
        nocapture=args.nocapture,
        dry_run=args.dry_run,
        build_only=args.build_only,
        charts=args.charts or bool(args.output),
    )

    runner = BenchRunner(config)
    rc = runner.run()

    if config.charts and Path(output_file).exists():
        print("\n  Generating performance charts...")
        chart_script = Path(__file__).parent / "bench_report.py"
        chart_rc = subprocess.run(
            [sys.executable, str(chart_script), output_file, "--output-dir", ".bench-results/charts"],
            cwd=PROJECT_ROOT,
        )
        if chart_rc.returncode != 0:
            print("  WARNING: Chart generation failed")

    return rc


if __name__ == "__main__":
    sys.exit(main())
