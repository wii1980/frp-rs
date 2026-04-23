#!/usr/bin/env python3
"""FRP-RS Benchmark Chart Generator

Generates graphical performance comparison charts from benchmark JSON results.

Usage:
    python3 scripts/bench_report.py results.json                     # Generate all charts
    python3 scripts/bench_report.py results.json --output-dir charts/ # Custom output directory
    python3 scripts/bench_report.py results.json --chart throughput   # Specific chart only

Charts generated:
    1. throughput_comparison.png  - TCP/UDP/TLS/Yamux throughput Rust vs Go (bar chart)
    2. concurrent_scaling.png     - Connection scaling comparison (line chart)
    3. latency_comparison.png     - Connection latency p50/p95/p99 (grouped bar chart)
    4. transport_overhead.png     - Encryption/compression overhead (stacked bar chart)
    5. summary_dashboard.png      - Combined dashboard with all metrics
"""

import argparse
import json
import sys
from pathlib import Path
from collections import defaultdict

try:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import matplotlib.font_manager as fm
    import numpy as np
except ImportError:
    print("ERROR: matplotlib and numpy are required. Install with:")
    print("  pip3 install matplotlib numpy")
    sys.exit(1)

STYLE = {
    "rust_color": "#DEA584",
    "go_color": "#00ADD8",
    "rust_label": "Rust (frp-rs)",
    "go_label": "Go (frp)",
    "bg_color": "#FFFFFF",
    "grid_color": "#E0E0E0",
    "text_color": "#333333",
    "title_size": 14,
    "label_size": 11,
    "tick_size": 9,
    "dpi": 150,
}

CHINESE_FONT_CANDIDATES = [
    "WenQuanYi Micro Hei",
    "Noto Sans CJK SC",
    "Source Han Sans SC",
    "SimHei",
    "DejaVu Sans",
]


def find_cjk_font():
    available = {f.name for f in fm.fontManager.ttflist}
    for candidate in CHINESE_FONT_CANDIDATES:
        if candidate in available:
            return candidate
    return None


def setup_plot_style():
    plt.rcParams.update({
        "figure.facecolor": STYLE["bg_color"],
        "axes.facecolor": STYLE["bg_color"],
        "axes.grid": True,
        "grid.color": STYLE["grid_color"],
        "grid.alpha": 0.7,
        "text.color": STYLE["text_color"],
        "axes.labelcolor": STYLE["text_color"],
        "xtick.color": STYLE["text_color"],
        "ytick.color": STYLE["text_color"],
        "font.size": STYLE["label_size"],
        "axes.titlesize": STYLE["title_size"],
        "figure.titlesize": 16,
    })


def load_results(path: str) -> dict:
    with open(path) as f:
        return json.load(f)


def extract_metrics(data: dict) -> dict:
    metrics = {
        "throughput": defaultdict(dict),
        "latency": defaultdict(dict),
        "concurrent": defaultdict(dict),
        "udp": defaultdict(dict),
    }

    for result in data.get("results", []):
        for m in result.get("metrics", []):
            bench = m.get("benchmark", "")
            impl = m.get("implementation", "unknown")

            if "throughput_mbps" in m:
                metrics["throughput"][bench][impl] = m["throughput_mbps"]

            if "p50_us" in m:
                metrics["latency"][bench][impl] = {
                    "p50": m.get("p50_us", 0),
                    "p95": m.get("p95_us", 0),
                    "p99": m.get("p99_us", 0),
                    "mean": m.get("mean_us", 0),
                }

            if "rate_per_sec" in m:
                metrics["concurrent"][bench][impl] = {
                    "rate": m["rate_per_sec"],
                    "success": m.get("success", 0),
                    "total": m.get("total", 0),
                }

            if "loss_pct" in m:
                metrics["udp"][bench][impl] = {
                    "throughput": m.get("throughput_mbps", 0),
                    "loss_pct": m["loss_pct"],
                }

    return metrics


def chart_throughput_comparison(metrics: dict, output_dir: Path):
    throughput = metrics["throughput"]
    if not throughput:
        print("  SKIP: No throughput data")
        return

    labels_map = {
        "perf_tcp_throughput_rust_10mb": "TCP 10MB",
        "perf_tcp_throughput_go_10mb": "TCP 10MB",
        "perf_tcp_throughput_rust_100mb": "TCP 100MB",
        "perf_tcp_throughput_go_100mb": "TCP 100MB",
        "perf_yamux_throughput_rust": "Yamux 10MB",
        "perf_yamux_throughput_go": "Yamux 10MB",
        "perf_tls_throughput_rust": "TLS 10MB",
        "perf_tls_throughput_go": "TLS 10MB",
    }

    scenarios = defaultdict(dict)
    for bench, impls in throughput.items():
        for impl, mbps in impls.items():
            for key, label in labels_map.items():
                if bench.startswith(key.replace(f"_{impl}", "")) or bench == key:
                    scenarios[label][impl] = mbps
                    break

    if not scenarios:
        for bench, impls in throughput.items():
            base = bench.replace("_rust", "").replace("_go", "")
            label = base.replace("perf_", "").replace("_", " ").title()
            scenarios[label].update(impls)

    if not scenarios:
        return

    sorted_scenarios = sorted(scenarios.items())
    labels = [s[0] for s in sorted_scenarios]
    rust_vals = [s[1].get("rust", 0) for s in sorted_scenarios]
    go_vals = [s[1].get("go", 0) for s in sorted_scenarios]

    x = np.arange(len(labels))
    width = 0.35

    fig, ax = plt.subplots(figsize=(max(10, len(labels) * 2), 7))
    bars_rust = ax.bar(x - width / 2, rust_vals, width, label=STYLE["rust_label"],
                       color=STYLE["rust_color"], edgecolor="white", linewidth=0.5)
    bars_go = ax.bar(x + width / 2, go_vals, width, label=STYLE["go_label"],
                     color=STYLE["go_color"], edgecolor="white", linewidth=0.5)

    for bar in bars_rust:
        if bar.get_height() > 0:
            ax.annotate(f'{bar.get_height():.1f}',
                       xy=(bar.get_x() + bar.get_width() / 2, bar.get_height()),
                       xytext=(0, 3), textcoords="offset points",
                       ha='center', va='bottom', fontsize=8)
    for bar in bars_go:
        if bar.get_height() > 0:
            ax.annotate(f'{bar.get_height():.1f}',
                       xy=(bar.get_x() + bar.get_width() / 2, bar.get_height()),
                       xytext=(0, 3), textcoords="offset points",
                       ha='center', va='bottom', fontsize=8)

    ax.set_ylabel("Throughput (MB/s)")
    ax.set_title("Throughput Comparison: Rust (frp-rs) vs Go (frp)")
    ax.set_xticks(x)
    ax.set_xticklabels(labels, rotation=30, ha="right")
    ax.legend(loc="upper right")

    fig.tight_layout()
    path = output_dir / "throughput_comparison.png"
    fig.savefig(path, dpi=STYLE["dpi"])
    plt.close(fig)
    print(f"  Generated: {path}")


def chart_concurrent_scaling(metrics: dict, output_dir: Path):
    concurrent = metrics["concurrent"]
    if not concurrent:
        print("  SKIP: No concurrent scaling data")
        return

    rust_data = {}
    go_data = {}
    for bench, impls in concurrent.items():
        for impl, vals in impls.items():
            n = vals.get("total", 0)
            rate = vals.get("rate", 0)
            if n > 0:
                if impl == "rust":
                    rust_data[n] = rate
                elif impl == "go":
                    go_data[n] = rate

    if not rust_data and not go_data:
        return

    all_ns = sorted(set(list(rust_data.keys()) + list(go_data.keys())))

    fig, ax = plt.subplots(figsize=(10, 6))

    if rust_data:
        ns_r = sorted(rust_data.keys())
        ax.plot(ns_r, [rust_data[n] for n in ns_r], "o-",
                color=STYLE["rust_color"], label=STYLE["rust_label"],
                linewidth=2, markersize=8)
    if go_data:
        ns_g = sorted(go_data.keys())
        ax.plot(ns_g, [go_data[n] for n in ns_g], "s-",
                color=STYLE["go_color"], label=STYLE["go_label"],
                linewidth=2, markersize=8)

    ax.set_xlabel("Concurrent Connections")
    ax.set_ylabel("Connection Rate (conn/s)")
    ax.set_title("Connection Scaling: Rust vs Go")
    ax.set_xticks(all_ns)
    ax.legend(loc="upper left")
    ax.set_xscale("log")
    ax.set_yscale("log")

    fig.tight_layout()
    path = output_dir / "concurrent_scaling.png"
    fig.savefig(path, dpi=STYLE["dpi"])
    plt.close(fig)
    print(f"  Generated: {path}")


def chart_latency_comparison(metrics: dict, output_dir: Path):
    latency = metrics["latency"]
    if not latency:
        print("  SKIP: No latency data")
        return

    groups = defaultdict(lambda: defaultdict(dict))
    for bench, impls in latency.items():
        for impl, vals in impls.items():
            base = bench.replace("_rust", "").replace("_go", "").replace("_100", "")
            label = base.replace("perf_", "").replace("_", " ").title()
            groups[label][impl] = vals

    if not groups:
        return

    sorted_groups = sorted(groups.items())
    n_groups = len(sorted_groups)
    percentiles = ["p50", "p95", "p99"]
    n_bars = len(percentiles)

    fig, axes = plt.subplots(1, n_groups, figsize=(max(12, n_groups * 4), 7), squeeze=False)
    axes = axes[0]

    for idx, (label, impls) in enumerate(sorted_groups):
        ax = axes[idx]
        x = np.arange(n_bars)
        width = 0.35

        rust_vals = [impls.get("rust", {}).get(p, 0) / 1000.0 for p in percentiles]
        go_vals = [impls.get("go", {}).get(p, 0) / 1000.0 for p in percentiles]

        ax.bar(x - width / 2, rust_vals, width, color=STYLE["rust_color"],
               label=STYLE["rust_label"], edgecolor="white", linewidth=0.5)
        ax.bar(x + width / 2, go_vals, width, color=STYLE["go_color"],
               label=STYLE["go_label"], edgecolor="white", linewidth=0.5)

        ax.set_xticks(x)
        ax.set_xticklabels(["p50", "p95", "p99"])
        ax.set_ylabel("Latency (ms)")
        ax.set_title(label, fontsize=10)

    axes[0].legend(loc="upper left", fontsize=8)
    fig.suptitle("Latency Comparison: Rust vs Go", fontsize=14, y=1.02)
    fig.tight_layout()
    path = output_dir / "latency_comparison.png"
    fig.savefig(path, dpi=STYLE["dpi"], bbox_inches="tight")
    plt.close(fig)
    print(f"  Generated: {path}")


def chart_transport_overhead(metrics: dict, output_dir: Path):
    throughput = metrics["throughput"]
    if not throughput:
        print("  SKIP: No throughput data for overhead chart")
        return

    categories = {
        "Plain TCP": ("perf_tcp_throughput", "10mb"),
        "TLS": ("perf_tls_throughput", ""),
        "Yamux": ("perf_yamux_throughput", ""),
        "Encryption": ("perf_encryption", ""),
        "Compression": ("perf_compression", ""),
        "Enc+Comp": ("perf_encrypt_compress", ""),
    }

    labels = []
    rust_vals = []
    go_vals = []

    for cat_name, (prefix, suffix) in categories.items():
        rust_key = f"{prefix}_rust"
        go_key = f"{prefix}_go"
        if suffix:
            rust_key = f"{prefix}_rust_{suffix}"
            go_key = f"{prefix}_go_{suffix}"

        rust_mbps = None
        go_mbps = None

        for bench, impls in throughput.items():
            for impl, mbps in impls.items():
                if impl == "rust" and (bench == rust_key or bench.startswith(prefix) and impl == "rust"):
                    if "tls" in cat_name.lower() or "yamux" in cat_name.lower() or "encrypt" in cat_name.lower() or "compress" in cat_name.lower() or "tcp" in cat_name.lower():
                        rust_mbps = mbps
                if impl == "go" and (bench == go_key or bench.startswith(prefix) and impl == "go"):
                    if "tls" in cat_name.lower() or "yamux" in cat_name.lower() or "encrypt" in cat_name.lower() or "compress" in cat_name.lower() or "tcp" in cat_name.lower():
                        go_mbps = mbps

        if rust_mbps is not None or go_mbps is not None:
            labels.append(cat_name)
            rust_vals.append(rust_mbps or 0)
            go_vals.append(go_mbps or 0)

    if not labels:
        for bench, impls in throughput.items():
            base = bench.replace("_rust", "").replace("_go", "")
            base = base.replace("_10mb", "").replace("_100mb", "")
            if base not in [l.replace(" ", "").lower() for l in labels]:
                labels.append(base.replace("perf_", "").replace("_", " ").title())

        for bench, impls in throughput.items():
            base = bench.replace("_rust", "").replace("_go", "")
            base = base.replace("_10mb", "").replace("_100mb", "").replace("perf_", "")
            label = base.replace("_", " ").title()
            if label not in labels:
                continue
            idx = labels.index(label)
            for impl, mbps in impls.items():
                if impl == "rust":
                    rust_vals[idx] = mbps
                elif impl == "go":
                    go_vals[idx] = mbps

    if not labels:
        return

    x = np.arange(len(labels))
    width = 0.35

    fig, ax = plt.subplots(figsize=(max(10, len(labels) * 2), 7))
    ax.bar(x - width / 2, rust_vals, width, color=STYLE["rust_color"],
           label=STYLE["rust_label"], edgecolor="white", linewidth=0.5)
    ax.bar(x + width / 2, go_vals, width, color=STYLE["go_color"],
           label=STYLE["go_label"], edgecolor="white", linewidth=0.5)

    ax.set_ylabel("Throughput (MB/s)")
    ax.set_title("Transport Feature Overhead: Rust vs Go")
    ax.set_xticks(x)
    ax.set_xticklabels(labels, rotation=30, ha="right")
    ax.legend(loc="upper right")

    fig.tight_layout()
    path = output_dir / "transport_overhead.png"
    fig.savefig(path, dpi=STYLE["dpi"])
    plt.close(fig)
    print(f"  Generated: {path}")


def _normalize_group_key(bench: str) -> str:
    """将 benchmark 名归一化为分组 key，去掉 _rust/_go/_10mb/_100mb 等后缀"""
    return (bench
            .replace("_rust", "").replace("_go", "")
            .replace("_10mb", "").replace("_100mb", "")
            .replace("perf_", "").replace("stress_", "")
            .strip())


def chart_summary_dashboard(metrics: dict, output_dir: Path):
    fig, axes = plt.subplots(2, 2, figsize=(16, 12))

    ax1, ax2, ax3, ax4 = axes.flatten()

    # Panel 1: Throughput（按归一化名称分组 Rust/Go）
    throughput = metrics["throughput"]
    if throughput:
        grouped = defaultdict(lambda: {"rust": 0, "go": 0})
        for bench, impls in sorted(throughput.items()):
            base = _normalize_group_key(bench)
            for impl, mbps in impls.items():
                grouped[base][impl] = mbps

        # 仅展示有 perf 对比数据的条目（过滤掉 stress-only）
        perf_grouped = {}
        for bench, impls in sorted(throughput.items()):
            if bench.startswith("perf_"):
                base = _normalize_group_key(bench)
                if base not in perf_grouped:
                    perf_grouped[base] = grouped[base]

        labels = list(perf_grouped.keys())
        rust_vals = [perf_grouped[l].get("rust", 0) for l in labels]
        go_vals = [perf_grouped[l].get("go", 0) for l in labels]

        x = np.arange(len(labels))
        width = 0.35
        ax1.bar(x - width / 2, rust_vals, width, color=STYLE["rust_color"], label="Rust")
        ax1.bar(x + width / 2, go_vals, width, color=STYLE["go_color"], label="Go")
        ax1.set_xticks(x)
        ax1.set_xticklabels(labels, rotation=45, ha="right", fontsize=8)
        ax1.set_ylabel("MB/s")
        ax1.set_title("Throughput")
        ax1.legend(fontsize=8)

    # Panel 2: Connection Scaling
    concurrent = metrics["concurrent"]
    if concurrent:
        rust_data = {}
        go_data = {}
        for bench, impls in concurrent.items():
            for impl, vals in impls.items():
                n = vals.get("total", 0)
                rate = vals.get("rate", 0)
                if n > 0:
                    if impl == "rust":
                        rust_data[n] = rate
                    else:
                        go_data[n] = rate
        if rust_data:
            ns = sorted(rust_data.keys())
            ax2.plot(ns, [rust_data[n] for n in ns], "o-", color=STYLE["rust_color"], label="Rust", linewidth=2)
        if go_data:
            ns = sorted(go_data.keys())
            ax2.plot(ns, [go_data[n] for n in ns], "s-", color=STYLE["go_color"], label="Go", linewidth=2)
        ax2.set_xlabel("Connections")
        ax2.set_ylabel("conn/s")
        ax2.set_title("Connection Scaling")
        ax2.legend(fontsize=8)
        ax2.set_xscale("log")
        ax2.set_yscale("log")

    # Panel 3: Latency
    latency = metrics["latency"]
    if latency:
        labels = []
        rust_p50 = []
        go_p50 = []
        for bench, impls in sorted(latency.items()):
            base = bench.replace("_rust", "").replace("_go", "").replace("_100", "").replace("perf_", "")
            if base in labels:
                idx = labels.index(base)
                for impl, vals in impls.items():
                    if impl == "rust":
                        rust_p50[idx] = vals.get("p50", 0) / 1000.0
                    else:
                        go_p50[idx] = vals.get("p50", 0) / 1000.0
            else:
                labels.append(base.replace("_", " "))
                rust_p50.append(impls.get("rust", {}).get("p50", 0) / 1000.0)
                go_p50.append(impls.get("go", {}).get("p50", 0) / 1000.0)

        x = np.arange(len(labels))
        width = 0.35
        ax3.bar(x - width / 2, rust_p50, width, color=STYLE["rust_color"], label="Rust")
        ax3.bar(x + width / 2, go_p50, width, color=STYLE["go_color"], label="Go")
        ax3.set_xticks(x)
        ax3.set_xticklabels(labels, rotation=45, ha="right", fontsize=8)
        ax3.set_ylabel("ms")
        ax3.set_title("Latency (p50)")
        ax3.legend(fontsize=8)

    # Panel 4: Summary table（按归一化名称分组，一行显示 Rust+Go）
    ax4.axis("off")
    table_data = []
    throughput = metrics["throughput"]

    grouped_table = defaultdict(lambda: {"rust": 0, "go": 0})
    for bench, impls in sorted(throughput.items()):
        if not bench.startswith("perf_"):
            continue
        base = bench.replace("_rust", "").replace("_go", "").replace("_10mb", " 10M").replace("_100mb", " 100M").replace("perf_", "")
        for impl, mbps in impls.items():
            grouped_table[base][impl] = mbps

    for base, vals in sorted(grouped_table.items()):
        rust_v = vals.get("rust", 0)
        go_v = vals.get("go", 0)
        delta = ((rust_v - go_v) / go_v * 100) if go_v > 0 else 0
        table_data.append([base, f"{rust_v:.1f}", f"{go_v:.1f}", f"{delta:+.1f}%"])

    if table_data:
        tbl = ax4.table(cellText=table_data,
                        colLabels=["Benchmark", "Rust", "Go", "Delta"],
                        loc="center",
                        cellLoc="center")
        tbl.auto_set_font_size(False)
        tbl.set_fontsize(8)
        tbl.scale(1, 1.3)
        ax4.set_title("Summary", fontsize=12, pad=20)

    fig.suptitle("FRP-RS Performance Benchmark Dashboard\nRust (frp-rs) vs Go (frp)", fontsize=16, y=0.98)
    fig.tight_layout(rect=[0, 0, 1, 0.95])

    path = output_dir / "summary_dashboard.png"
    fig.savefig(path, dpi=STYLE["dpi"])
    plt.close(fig)
    print(f"  Generated: {path}")


def main():
    parser = argparse.ArgumentParser(description="FRP-RS Benchmark Chart Generator")
    parser.add_argument("input", help="JSON results file from bench_runner.py --output")
    parser.add_argument("--output-dir", "-o", default=".bench-results/charts", help="Output directory for charts")
    parser.add_argument("--chart", "-c", choices=["throughput", "scaling", "latency", "overhead", "dashboard", "all"],
                        default="all", help="Which chart to generate")
    args = parser.parse_args()

    data = load_results(args.input)
    metrics = extract_metrics(data)
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    setup_plot_style()
    cjk = find_cjk_font()
    if cjk:
        plt.rcParams["font.family"] = cjk

    print(f"Generating charts from: {args.input}")
    print(f"Output directory: {output_dir}")
    print()

    chart_map = {
        "throughput": chart_throughput_comparison,
        "scaling": chart_concurrent_scaling,
        "latency": chart_latency_comparison,
        "overhead": chart_transport_overhead,
        "dashboard": chart_summary_dashboard,
    }

    if args.chart == "all":
        for name, func in chart_map.items():
            print(f"  Generating {name} chart...")
            func(metrics, output_dir)
    else:
        chart_map[args.chart](metrics, output_dir)

    print()
    print("Done! Charts saved to:", output_dir)


if __name__ == "__main__":
    main()
