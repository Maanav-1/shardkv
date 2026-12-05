#!/usr/bin/env python3
"""Throughput/latency table from bench perf --summary CSV(s), median over repeats.

usage: perf_table.py SUMMARY.csv [MORE.csv ...] [--plot-prefix PREFIX]

Groups rows by (shards, read_ratio, clients) and prints the median throughput,
p50 and p99 latency over the repeats. With --plot-prefix writes
PREFIX-throughput.png and PREFIX-latency.png (needs matplotlib).
"""
import argparse
import sys

from skv_common import fmt, fnum, get_plt, md_table, median, read_csv_rows


def load_points(paths):
    """Returns {(shards, read_ratio, clients): [row, ...]}."""
    groups = {}
    for p in paths:
        for r in read_csv_rows(p):
            if r.get("workload", "perf") != "perf":
                continue
            key = (int(fnum(r["shards"], 0)), fnum(r["read_ratio"]), int(fnum(r["clients"], 0)))
            groups.setdefault(key, []).append(r)
    return groups


def summarize(groups):
    """Returns sorted list of dicts with medians per point."""
    out = []
    for key in sorted(groups):
        rows = groups[key]
        tps = [fnum(r["throughput"]) for r in rows]
        out.append({
            "shards": key[0], "read_ratio": key[1], "clients": key[2], "n": len(rows),
            "throughput": median(tps), "tp_min": min(tps), "tp_max": max(tps),
            "p50": median([fnum(r["lat_p50_ms"]) for r in rows]),
            "p99": median([fnum(r["lat_p99_ms"]) for r in rows]),
            "mean": median([fnum(r["lat_mean_ms"]) for r in rows]),
            "failed": sum(int(fnum(r.get("ops_failed"), 0)) for r in rows),
        })
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("summary", nargs="+")
    ap.add_argument("--plot-prefix")
    a = ap.parse_args()

    pts = summarize(load_points(a.summary))
    if not pts:
        print("no perf rows found")
        return 1
    rows = [[p["shards"], fmt(p["read_ratio"], 2), p["clients"], p["n"], fmt(p["throughput"], 0),
             "%s-%s" % (fmt(p["tp_min"], 0), fmt(p["tp_max"], 0)), fmt(p["p50"], 2), fmt(p["p99"], 2),
             p["failed"]] for p in pts]
    print(md_table(["shards", "read ratio", "clients", "repeats", "median ops/s", "min-max ops/s",
                    "p50 ms", "p99 ms", "failed ops"], rows))
    for rr in sorted(set(p["read_ratio"] for p in pts)):
        for s in sorted(set(p["shards"] for p in pts)):
            sel = [p for p in pts if p["read_ratio"] == rr and p["shards"] == s]
            if sel:
                best = max(sel, key=lambda p: p["throughput"])
                print("PEAK shards=%d read_ratio=%.2f throughput=%.0f clients=%d p50_ms=%.2f p99_ms=%.2f"
                      % (s, rr, best["throughput"], best["clients"], best["p50"], best["p99"]))

    if a.plot_prefix:
        plt = get_plt()
        if plt:
            series = sorted(set((p["shards"], p["read_ratio"]) for p in pts))
            fig, ax = plt.subplots(figsize=(7, 4.5))
            for s, rr in series:
                sel = [p for p in pts if p["shards"] == s and p["read_ratio"] == rr]
                ax.plot([p["clients"] for p in sel], [p["throughput"] for p in sel], marker="o",
                        label="%d shard(s), %.0f%% reads" % (s, rr * 100))
            ax.set_xscale("log", base=2)
            ax.set_xlabel("concurrent clients")
            ax.set_ylabel("throughput (ops/s, median of repeats)")
            ax.legend()
            ax.grid(alpha=0.3)
            fig.tight_layout()
            fig.savefig(a.plot_prefix + "-throughput.png", dpi=120)
            fig, ax = plt.subplots(figsize=(7, 4.5))
            for s, rr in series:
                sel = [p for p in pts if p["shards"] == s and p["read_ratio"] == rr]
                cl = [p["clients"] for p in sel]
                l1 = ax.plot(cl, [p["p50"] for p in sel], marker="o",
                             label="p50, %d shard(s), %.0f%% reads" % (s, rr * 100))
                ax.plot(cl, [p["p99"] for p in sel], marker="^", ls="--", color=l1[0].get_color(),
                        label="p99, %d shard(s), %.0f%% reads" % (s, rr * 100))
            ax.set_xscale("log", base=2)
            ax.set_yscale("log")
            ax.set_xlabel("concurrent clients")
            ax.set_ylabel("latency (ms)")
            ax.legend(fontsize=8)
            ax.grid(alpha=0.3)
            fig.tight_layout()
            fig.savefig(a.plot_prefix + "-latency.png", dpi=120)
            print("wrote %s-throughput.png and %s-latency.png" % (a.plot_prefix, a.plot_prefix))
    return 0


if __name__ == "__main__":
    sys.exit(main())
