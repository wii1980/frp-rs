#!/usr/bin/env python3
"""
FRP-RS E2E Test Automation Script

This script runs FRP-RS (Rust implementation) e2e tests.

Usage:
    python3 scripts/e2e_runner.py                    # Run all tests
    python3 scripts/e2e_runner.py --suite basic      # Run specific test file
    python3 scripts/e2e_runner.py --test test_name       # Run specific test
    python3 scripts/e2e_runner.py --release          # Build with release mode
    python3 scripts/e2e_runner.py --debug             # Run with debug output
"""

import argparse
import os
import subprocess
import sys
import json
import time
from pathlib import Path
from dataclasses import dataclass
from typing import Optional, List


PROJECT_ROOT = Path(__file__).parent.parent.resolve()


@dataclass
class TestConfig:
    """Test configuration"""
    test_name: Optional[str] = None
    test_file: Optional[str] = None
    package: Optional[str] = None
    release: bool = False
    debug: bool = False
    parallel: int = 1
    dry_run: bool = False
    report: bool = False
    timeout: int = 3600
    features: Optional[str] = None
    nocapture: bool = False
    show_output: bool = False
    e2e: bool = False
    skip_bench: bool = True


class TestRunner:
    def __init__(self, config: TestConfig):
        self.config = config

    def _build_cargo_args(self) -> List[str]:
        args = ["cargo", "test"]

        if self.config.package:
            args.extend(["-p", self.config.package])

        if self.config.test_file:
            args.extend(["--test", self.config.test_file])
        elif self.config.test_name:
            args.extend(["--test", self.config.test_name])

        if self.config.release:
            args.append("--release")

        if not self.config.test_name and not self.config.package:
            args.append("--workspace")

        args.extend(["--", "--test-threads", str(self.config.parallel)])

        if self.config.nocapture:
            args.append("--nocapture")

        if self.config.show_output:
            args.append("--show-output")

        if self.config.e2e:
            args.append("--ignored")
            if self.config.skip_bench:
                args.extend(["--skip", "bench_"])

        return args

    def run(self) -> int:
        print("=" * 60)
        print("FRP-RS Test Runner")
        print("=" * 60)
        print(f"Project: {PROJECT_ROOT}")
        print(f"Test: {self.config.test_name or 'all'}")
        print(f"Release: {self.config.release}")
        print(f"Parallel: {self.config.parallel}")
        print("=" * 60 + "\n")

        args = self._build_cargo_args()

        if self.config.dry_run:
            print("Dry run mode - showing command:")
            print(f"cd {PROJECT_ROOT} && {' '.join(args)}")
            return 0

        start_time = time.time()
        result = subprocess.run(args, cwd=PROJECT_ROOT)
        elapsed = time.time() - start_time

        print("\n" + "=" * 60)
        print(f"Test completed in {elapsed:.2f} seconds")
        print(f"Exit code: {result.returncode}")
        print("=" * 60)

        return result.returncode


def list_test_suites():
    print("\nAvailable packages:")
    print("-" * 40)

    packages = ["frp-common", "frp-client", "frp-server", "frpc", "frps"]
    for pkg in packages:
        print(f"  {pkg}")
    print()


def main():
    parser = argparse.ArgumentParser(
        description="FRP-RS Test Automation Script",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  %(prog)s                           # Run all tests
  %(prog)s --test e2e_proxy          # Run e2e_proxy tests
  %(prog)s --release                 # Build with release mode
  %(prog)s --parallel 4              # Run with 4 parallel threads
  %(prog)s --dry-run                # Show command without running
  %(prog)s --list-suites            # List available test suites
"""
    )

    parser.add_argument(
        "--test", "-t",
        help="Specific test to run (test name)"
    )
    parser.add_argument(
        "--suite", "-s",
        dest="test_file",
        help="Test file to run (e2e_basic, e2e_proxy, etc.)"
    )
    parser.add_argument(
        "--package", "-p",
        help="Specific package to test"
    )
    parser.add_argument(
        "--e2e", "-e",
        action="store_true",
        help="Run E2E tests (includes ignored tests)"
    )
    parser.add_argument(
        "--with-bench",
        action="store_true",
        help="Include bench tests (skipped by default with --e2e)"
    )
    parser.add_argument(
        "--release", "-r",
        action="store_true",
        help="Build with release mode"
    )
    parser.add_argument(
        "--parallel",
        type=int,
        default=1,
        help="Number of parallel test threads"
    )
    parser.add_argument(
        "--debug",
        action="store_true",
        help="Enable debug mode"
    )
    parser.add_argument(
        "--nocapture",
        action="store_true",
        help="Don't capture test output"
    )
    parser.add_argument(
        "--show-output",
        action="store_true",
        help="Show test output"
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Show command without running"
    )
    parser.add_argument(
        "--list-suites",
        action="store_true",
        help="List available test suites"
    )

    args = parser.parse_args()

    if args.list_suites:
        list_test_suites()
        return 0

    config = TestConfig(
        test_name=args.test,
        test_file=args.test_file,
        package=args.package,
        release=args.release,
        parallel=args.parallel,
        dry_run=args.dry_run,
        nocapture=args.nocapture,
        show_output=args.show_output,
        e2e=args.e2e,
        skip_bench=not args.with_bench,
    )

    runner = TestRunner(config)
    return runner.run()


if __name__ == "__main__":
    sys.exit(main())