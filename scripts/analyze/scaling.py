#!/usr/bin/env python3
"""Shard scaling: peak median throughput per shard count, from bench perf summaries.

usage: scaling.py SUMMARY.csv [MORE.csv ...] [--plot OUT.png]

For each (shards, read_ratio) takes the median throughput over repeats at each
client count and reports the peak over client counts, plus the speed-up relative
to the smallest shard count.
"""
import argparse
import sys

from perf_table import load_points, summarize
from skv_common import fmt, get_plt, md_table


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("summary", nargs="+")
    ap.add_argument("--plot")
    a = ap.parse_args()

    pts = summarize(load_points(a.summary))
    if not pts:
        print("no perf rows found")
        return 1
    peaks = {}
    for p in pts:
        k = (p["shards"], p["read_ratio"])
        if k not in peaks or p["throughput"] > peaks[k]["throughput"]:
            peaks[k] = p
    rows = []
    for rr in sorted(set(k[1] for k in peaks)):
        shard_counts = sorted(s for s, r in peaks if r == rr)
        base = peaks[(shard_counts[0], rr)]["throughput"]
        for s in shard_counts:
            p = peaks[(s, rr)]
            rows.append([s, fmt(rr, 2), fmt(p["throughput"], 0), p["clients"], fmt(p["p50"], 2),
                         fmt(p["p99"], 2), fmt(p["throughput"] / base if base else float("nan"), 2)])
            print("SCALING shards=%d read_ratio=%.2f peak_throughput=%.0f clients=%d speedup=%.2f"
                  % (s, rr, p["throughput"], p["clients"], p["throughput"] / base if base else 0))
    print(md_table(["shards", "read ratio", "peak median ops/s", "at clients", "p50 ms", "p99 ms",
                    "speed-up vs %d shard(s)" % min(k[0] for k in peaks)], rows))
    print()
    print("All points:")
    print(md_table(["shards", "read ratio", "clients", "repeats", "median ops/s", "p50 ms", "p99 ms"],
                   [[p["shards"], fmt(p["read_ratio"], 2), p["clients"], p["n"], fmt(p["throughput"], 0),
                     fmt(p["p50"], 2), fmt(p["p99"], 2)] for p in pts]))

    if a.plot:
        plt = get_plt()
        if plt:
            fig, axes = plt.subplots(1, 2, figsize=(12, 4.5))
            ax = axes[0]
            for rr in sorted(set(k[1] for k in peaks)):
                ss = sorted(s for s, r in peaks if r == rr)
                ax.plot(ss, [peaks[(s, rr)]["throughput"] for s in ss], marker="o",
                        label="%.0f%% reads" % (rr * 100))
            ax.set_xlabel("shards (3 replicas each)")
            ax.set_ylabel("peak throughput (ops/s)")
            ax.set_xticks(sorted(set(k[0] for k in peaks)))
            ax.legend()
            ax.grid(alpha=0.3)
            ax = axes[1]
            for s, rr in sorted(peaks):
                sel = [p for p in pts if p["shards"] == s and p["read_ratio"] == rr]
                ax.plot([p["clients"] for p in sel], [p["throughput"] for p in sel], marker="o",
                        label="%d shard(s), %.0f%% reads" % (s, rr * 100))
            ax.set_xscale("log", base=2)
            ax.set_xlabel("concurrent clients")
            ax.set_ylabel("throughput (ops/s)")
            ax.legend(fontsize=8)
            ax.grid(alpha=0.3)
            fig.tight_layout()
            fig.savefig(a.plot, dpi=120)
            print("wrote %s" % a.plot)
    return 0


if __name__ == "__main__":
    sys.exit(main())
