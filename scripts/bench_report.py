#!/usr/bin/env python3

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


def has_go_data(metrics: dict) -> bool:
    for category in metrics.values():
        for bench, impls in category.items():
            if isinstance(impls, dict) and "go" in impls:
                val = impls["go"]
                if isinstance(val, (int, float)) and val > 0:
                    return True
                if isinstance(val, dict):
                    if val.get("rate", 0) > 0 or val.get("p50", 0) > 0:
                        return True
    return False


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


def _annotate_bars(ax, bars, fmt=".1f", fontsize=7.5, y_offset=4, unit=""):
    used_positions = []
    for bar in bars:
        h = bar.get_height()
        if h <= 0:
            continue
        xc = bar.get_x() + bar.get_width() / 2
        val_str = f'{h:{fmt}}{unit}'
        # Check if this position overlaps with a previous annotation
        final_y = h
        for prev_x, prev_h in used_positions:
            if abs(prev_x - xc) < bar.get_width() * 1.2 and abs(prev_h - h) < h * 0.15:
                final_y = h + h * 0.08
        used_positions.append((xc, h))
        ax.annotate(val_str, xy=(xc, final_y),
                    xytext=(0, y_offset), textcoords="offset points",
                    ha='center', va='bottom', fontsize=fontsize,
                    bbox=dict(boxstyle="round,pad=0.15", fc="white", ec="none", alpha=0.7))


def _draw_grouped_bars(ax, labels, rust_vals, go_vals, title, ylabel="Throughput (MB/s)", unit=""):
    x = np.arange(len(labels))
    has_go = any(v > 0 for v in go_vals)

    if has_go:
        width = 0.35
        bars_r = ax.bar(x - width / 2, rust_vals, width, color=STYLE["rust_color"],
                        label=STYLE["rust_label"], edgecolor="white", linewidth=0.5)
        bars_g = ax.bar(x + width / 2, go_vals, width, color=STYLE["go_color"],
                        label=STYLE["go_label"], edgecolor="white", linewidth=0.5)
        _annotate_bars(ax, bars_r, unit=unit)
        _annotate_bars(ax, bars_g, unit=unit)
        ax.set_title(f"{title}: Rust vs Go")
        ax.legend(loc="upper right")
    else:
        bars_r = ax.bar(x, rust_vals, 0.5, color=STYLE["rust_color"],
                        label=STYLE["rust_label"], edgecolor="white", linewidth=0.5)
        _annotate_bars(ax, bars_r, unit=unit)
        ax.set_title(title)
        ax.legend(loc="upper right")

    ax.set_ylabel(ylabel)
    ax.set_xticks(x)
    ax.set_xticklabels(labels, rotation=30, ha="right")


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
        "perf_yamux_throughput_rust": "Yamux",
        "perf_yamux_throughput_go": "Yamux",
        "perf_yamux_concurrent_throughput_rust": "Yamux Multi",
        "perf_tls_throughput_rust": "TLS",
        "perf_tls_throughput_go": "TLS",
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
            label = base.replace("perf_", "").replace("stress_", "").replace("_", " ").title()
            scenarios[label].update(impls)

    if not scenarios:
        return

    sorted_scenarios = sorted(scenarios.items())
    labels = [s[0] for s in sorted_scenarios]
    rust_vals = [s[1].get("rust", 0) for s in sorted_scenarios]
    go_vals = [s[1].get("go", 0) for s in sorted_scenarios]

    fig, ax = plt.subplots(figsize=(max(10, len(labels) * 2), 7))
    _draw_grouped_bars(ax, labels, rust_vals, go_vals, "Throughput Comparison")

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

    has_go = bool(go_data)
    all_ns = sorted(set(list(rust_data.keys()) + list(go_data.keys())))

    fig, ax = plt.subplots(figsize=(10, 6))

    if rust_data:
        ns_r = sorted(rust_data.keys())
        ax.plot(ns_r, [rust_data[n] for n in ns_r], "o-",
                color=STYLE["rust_color"], label=STYLE["rust_label"],
                linewidth=2, markersize=8)
        for n in ns_r:
            ax.annotate(f'{rust_data[n]:.0f}', (n, rust_data[n]),
                        textcoords="offset points", xytext=(0, 12),
                        ha='center', va='bottom', fontsize=7.5,
                        bbox=dict(boxstyle="round,pad=0.15", fc="white", ec="none", alpha=0.7))
    if has_go:
        ns_g = sorted(go_data.keys())
        ax.plot(ns_g, [go_data[n] for n in ns_g], "s-",
                color=STYLE["go_color"], label=STYLE["go_label"],
                linewidth=2, markersize=8)
        for n in ns_g:
            ax.annotate(f'{go_data[n]:.0f}', (n, go_data[n]),
                        textcoords="offset points", xytext=(0, 12),
                        ha='center', va='bottom', fontsize=7.5,
                        bbox=dict(boxstyle="round,pad=0.15", fc="white", ec="none", alpha=0.7))

    ax.set_xlabel("Concurrent Connections")
    ax.set_ylabel("Connection Rate (conn/s)")
    ax.set_title("Connection Scaling: Rust vs Go" if has_go else "Connection Scaling")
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

    has_go = any("go" in impls for _, impls in sorted_groups)

    fig, axes = plt.subplots(1, n_groups, figsize=(max(12, n_groups * 4), 7), squeeze=False)
    axes = axes[0]

    for idx, (label, impls) in enumerate(sorted_groups):
        ax = axes[idx]
        x = np.arange(n_bars)

        rust_vals = [impls.get("rust", {}).get(p, 0) / 1000.0 for p in percentiles]
        go_vals = [impls.get("go", {}).get(p, 0) / 1000.0 for p in percentiles]

        if has_go:
            width = 0.35
            bars_r = ax.bar(x - width / 2, rust_vals, width, color=STYLE["rust_color"],
                            label=STYLE["rust_label"], edgecolor="white", linewidth=0.5)
            bars_g = ax.bar(x + width / 2, go_vals, width, color=STYLE["go_color"],
                            label=STYLE["go_label"], edgecolor="white", linewidth=0.5)
            _annotate_bars(ax, bars_r, fmt=".2f", fontsize=7)
            _annotate_bars(ax, bars_g, fmt=".2f", fontsize=7)
        else:
            bars_r = ax.bar(x, rust_vals, 0.5, color=STYLE["rust_color"],
                            label=STYLE["rust_label"], edgecolor="white", linewidth=0.5)
            _annotate_bars(ax, bars_r, fmt=".2f", fontsize=7)

        ax.set_xticks(x)
        ax.set_xticklabels(["p50", "p95", "p99"])
        ax.set_ylabel("Latency (ms)")
        ax.set_title(label, fontsize=10)

    axes[0].legend(loc="upper left", fontsize=8)
    fig.suptitle("Latency Comparison: Rust vs Go" if has_go else "Latency Comparison",
                 fontsize=14, y=1.02)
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
                if impl == "rust" and bench.startswith(prefix) and impl == "rust":
                    rust_mbps = mbps
                if impl == "go" and bench.startswith(prefix) and impl == "go":
                    go_mbps = mbps

        if rust_mbps is not None or go_mbps is not None:
            labels.append(cat_name)
            rust_vals.append(rust_mbps or 0)
            go_vals.append(go_mbps or 0)

    if not labels:
        for bench, impls in throughput.items():
            base = bench.replace("_rust", "").replace("_go", "")
            base = base.replace("_10mb", "").replace("_100mb", "")
            label = base.replace("perf_", "").replace("stress_", "").replace("_", " ").title()
            if label not in labels:
                labels.append(label)
                rust_vals.append(0)
                go_vals.append(0)
            idx = labels.index(label)
            for impl, mbps in impls.items():
                if impl == "rust":
                    rust_vals[idx] = mbps
                elif impl == "go":
                    go_vals[idx] = mbps

    if not labels:
        return

    fig, ax = plt.subplots(figsize=(max(10, len(labels) * 2), 7))
    _draw_grouped_bars(ax, labels, rust_vals, go_vals, "Transport Feature Overhead")

    fig.tight_layout()
    path = output_dir / "transport_overhead.png"
    fig.savefig(path, dpi=STYLE["dpi"])
    plt.close(fig)
    print(f"  Generated: {path}")


def _normalize_group_key(bench: str) -> str:
    return (bench
            .replace("_rust", "").replace("_go", "")
            .replace("_10mb", "").replace("_100mb", "")
            .replace("perf_", "").replace("stress_", "")
            .strip())


def _add_rust_advantage_arrow(ax, xy, win_text, loss_text, rust_wins, fontsize=7):
    """Add an arrow annotation showing whether Rust outperforms Go.
    
    Shows e.g. '✓ Rust +23%' when Rust wins, or '✗ Go +23%' when Go wins.
    """
    if rust_wins:
        label = f"Rust +{win_text}  <--"
        color = STYLE["rust_color"]
    else:
        label = f"Go +{loss_text}  <--"
        color = STYLE["go_color"]
    ax.annotate(
        label, xy=xy, xytext=(40, 15),
        textcoords="offset points", ha="left", va="bottom",
        fontsize=fontsize, color=color, fontweight="bold",
        arrowprops=dict(arrowstyle="->", color=color, lw=1.5, shrinkA=2, shrinkB=2),
        bbox=dict(boxstyle="round,pad=0.2", fc="white", ec=color, alpha=0.85, lw=0.8),
    )


def _add_throughput_arrows(ax, labels, rust_vals, go_vals):
    """Add arrows to throughput bars indicating Rust vs Go advantage (higher = better)."""
    for i, (label, rv, gv) in enumerate(zip(labels, rust_vals, go_vals)):
        if rv > 0 and gv > 0 and abs(rv - gv) / max(rv, gv) > 0.05:
            rust_wins = rv > gv
            pct = abs(rv - gv) / min(rv, gv) * 100
            if rust_wins:
                _add_rust_advantage_arrow(ax, (i - 0.175, rv), f"+{pct:.0f}%", f"+{pct:.0f}%", True)
            else:
                _add_rust_advantage_arrow(ax, (i + 0.175, gv), f"+{pct:.0f}%", f"+{pct:.0f}%", False)


def _add_latency_arrows(ax, labels, rust_vals, go_vals):
    """Add arrows to latency bars indicating Rust advantage (lower = better)."""
    for i, (rv, gv) in enumerate(zip(rust_vals, go_vals)):
        if rv > 0 and gv > 0 and abs(rv - gv) / max(rv, gv) > 0.05:
            rust_wins = rv < gv
            pct = abs(rv - gv) / min(rv, gv) * 100
            if rust_wins:
                _add_rust_advantage_arrow(ax, (i - 0.175, rv), f"-{pct:.0f}%", f"+{pct:.0f}%", True)
            else:
                _add_rust_advantage_arrow(ax, (i + 0.175, gv), f"+{pct:.0f}%", f"-{pct:.0f}%", False)


def chart_summary_dashboard(metrics: dict, output_dir: Path):
    go_present = has_go_data(metrics)

    fig, axes = plt.subplots(2, 2, figsize=(16, 12))
    ax1, ax2, ax3, ax4 = axes.flatten()

    # Panel 1: Throughput
    throughput = metrics["throughput"]
    if throughput:
        perf_grouped = defaultdict(lambda: {"rust": 0, "go": 0})
        for bench, impls in sorted(throughput.items()):
            if bench.startswith("perf_"):
                base = _normalize_group_key(bench)
                for impl, mbps in impls.items():
                    perf_grouped[base][impl] = mbps

        labels = list(perf_grouped.keys())
        rust_vals = [perf_grouped[l].get("rust", 0) for l in labels]
        go_vals = [perf_grouped[l].get("go", 0) for l in labels]

        x = np.arange(len(labels))
        if go_present:
            width = 0.35
            bars_r = ax1.bar(x - width / 2, rust_vals, width, color=STYLE["rust_color"], label="Rust")
            bars_g = ax1.bar(x + width / 2, go_vals, width, color=STYLE["go_color"], label="Go")
            _annotate_bars(ax1, bars_r, fontsize=6.5, unit=" MB/s")
            _annotate_bars(ax1, bars_g, fontsize=6.5, unit=" MB/s")
            _add_throughput_arrows(ax1, labels, rust_vals, go_vals)
        else:
            bars_r = ax1.bar(x, rust_vals, 0.5, color=STYLE["rust_color"], label="Rust")
            _annotate_bars(ax1, bars_r, fontsize=6.5, unit=" MB/s")

        ax1.set_xticks(x)
        ax1.set_xticklabels(labels, rotation=45, ha="right", fontsize=8)
        ax1.set_ylabel("MB/s")
        ax1.set_title("Throughput (higher is better)")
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
        if rust_data or go_data:
            all_ns = sorted(set(list(rust_data.keys()) + list(go_data.keys())))
            if rust_data:
                ns = sorted(rust_data.keys())
                ax2.plot(ns, [rust_data[n] for n in ns], "o-", color=STYLE["rust_color"], label="Rust", linewidth=2)
                for n in ns:
                    ax2.annotate(f'{rust_data[n]:.0f} conn/s', (n, rust_data[n]),
                                textcoords="offset points", xytext=(0, 10),
                                ha='center', va='bottom', fontsize=6.5,
                                bbox=dict(boxstyle="round,pad=0.15", fc="white", ec="none", alpha=0.7))
            if go_data:
                ns = sorted(go_data.keys())
                ax2.plot(ns, [go_data[n] for n in ns], "s-", color=STYLE["go_color"], label="Go", linewidth=2)
                for n in ns:
                    ax2.annotate(f'{go_data[n]:.0f} conn/s', (n, go_data[n]),
                                textcoords="offset points", xytext=(0, 10),
                                ha='center', va='bottom', fontsize=6.5,
                                bbox=dict(boxstyle="round,pad=0.15", fc="white", ec="none", alpha=0.7))
            # Arrow annotations for best concurrent performance point (higher = better)
            if go_present and rust_data and go_data:
                best_rust_n = max(rust_data, key=rust_data.get)
                best_go_n = max(go_data, key=go_data.get)
                best_rust_rate = rust_data[best_rust_n]
                best_go_rate = go_data[best_go_n]
                if best_rust_rate > 0 and best_go_rate > 0 and abs(best_rust_rate - best_go_rate) / max(best_rust_rate, best_go_rate) > 0.05:
                    rust_wins = best_rust_rate > best_go_rate
                    pct = abs(best_rust_rate - best_go_rate) / min(best_rust_rate, best_go_rate) * 100
                    if rust_wins:
                        _add_rust_advantage_arrow(ax2, (best_rust_n, best_rust_rate), f"+{pct:.0f}%", f"+{pct:.0f}%", True, fontsize=6.5)
                    else:
                        _add_rust_advantage_arrow(ax2, (best_go_n, best_go_rate), f"+{pct:.0f}%", f"+{pct:.0f}%", False, fontsize=6.5)
        ax2.set_xlabel("Connections")
        ax2.set_ylabel("conn/s")
        ax2.set_title("Connection Scaling (higher is better)")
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
        if go_present:
            width = 0.35
            bars_r = ax3.bar(x - width / 2, rust_p50, width, color=STYLE["rust_color"], label="Rust")
            bars_g = ax3.bar(x + width / 2, go_p50, width, color=STYLE["go_color"], label="Go")
            _annotate_bars(ax3, bars_r, fmt=".2f", fontsize=6.5, unit=" ms")
            _annotate_bars(ax3, bars_g, fmt=".2f", fontsize=6.5, unit=" ms")
            _add_latency_arrows(ax3, labels, rust_p50, go_p50)
        else:
            bars_r = ax3.bar(x, rust_p50, 0.5, color=STYLE["rust_color"], label="Rust")
            _annotate_bars(ax3, bars_r, fmt=".2f", fontsize=6.5, unit=" ms")
        ax3.set_xticks(x)
        ax3.set_xticklabels(labels, rotation=45, ha="right", fontsize=8)
        ax3.set_ylabel("ms")
        ax3.set_title("Latency p50 (lower is better)")
        ax3.legend(fontsize=8)

    # Panel 4: Summary table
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

    col_labels = ["Benchmark", "Rust\n(MB/s)", "Go\n(MB/s)", "Delta"] if go_present else ["Benchmark", "Rust (MB/s)"]
    for base, vals in sorted(grouped_table.items()):
        rust_v = vals.get("rust", 0)
        go_v = vals.get("go", 0)
        if go_present:
            delta = ((rust_v - go_v) / go_v * 100) if go_v > 0 else 0
            if abs(delta) > 5:
                mark = "+ " if delta > 0 else "- "
                table_data.append([base, f"{rust_v:.1f}", f"{go_v:.1f}", f"{mark}{delta:+.1f}%"])
            else:
                table_data.append([base, f"{rust_v:.1f}", f"{go_v:.1f}", f"{delta:+.1f}%"])
        else:
            table_data.append([base, f"{rust_v:.1f}"])

    if table_data:
        tbl = ax4.table(cellText=table_data,
                        colLabels=col_labels,
                        loc="center",
                        cellLoc="center")
        tbl.auto_set_font_size(False)
        tbl.set_fontsize(8)
        tbl.scale(1, 1.3)
        ax4.set_title("Summary", fontsize=12, pad=20)

    fig.suptitle(
        "FRP-RS Performance Benchmark Dashboard\nRust (frp-rs) vs Go (frp)" if go_present
        else "FRP-RS Performance Benchmark Dashboard",
        fontsize=16, y=0.98)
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
