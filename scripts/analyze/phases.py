#!/usr/bin/env python3
"""Per-phase throughput of one shard vs the other shards, from a bench timeline.

usage: phases.py TIMELINE.csv PHASES.csv [--shard 0] [--trim-ms 300] [--plot OUT.png]

PHASES.csv columns: phase,start_ms,end_ms (wall-clock ms). The first --trim-ms of
every phase is ignored so that operations that were already in flight at the
transition do not blur the numbers. Prints a markdown table and machine-readable
lines "PHASE <name> shard_ok_per_s=<x> shard_failed_per_s=<y> other_ok_per_s=<z>".
"""
import argparse
import sys

from skv_common import get_plt, md_table, read_csv_rows, read_timeline


def rate(rows, bucket, lo, hi, idx):
    """ops/s of column idx (1=ok, 2=failed) over buckets fully inside [lo, hi)."""
    total = 0
    nb = 0
    for r in rows:
        if r[0] >= lo and r[0] + bucket <= hi:
            total += r[idx]
            nb += 1
    if nb == 0:
        return float("nan")
    return total * 1000.0 / (nb * bucket)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("timeline")
    ap.add_argument("phases")
    ap.add_argument("--shard", type=int, default=0)
    ap.add_argument("--trim-ms", type=int, default=300)
    ap.add_argument("--plot")
    a = ap.parse_args()

    per_shard, bucket = read_timeline(a.timeline)
    phases = read_csv_rows(a.phases)
    mine = per_shard.get(a.shard, [])
    # merge all other shards into one series
    other = {}
    for s, rows in per_shard.items():
        if s == a.shard:
            continue
        for t, ok, failed in rows:
            o = other.setdefault(t, [0, 0])
            o[0] += ok
            o[1] += failed
    other_rows = sorted((t, v[0], v[1]) for t, v in other.items())

    table = []
    for p in phases:
        lo = int(p["start_ms"]) + a.trim_ms
        hi = int(p["end_ms"])
        s_ok = rate(mine, bucket, lo, hi, 1)
        s_fail = rate(mine, bucket, lo, hi, 2)
        o_ok = rate(other_rows, bucket, lo, hi, 1) if other_rows else float("nan")
        table.append([p["phase"], "%.1f" % ((hi - int(p["start_ms"])) / 1000.0),
                      "%.0f" % s_ok, "%.0f" % s_fail, "%.0f" % o_ok])
    print("timeline bucket = %d ms; first %d ms of each phase ignored" % (bucket, a.trim_ms))
    print(md_table(["phase", "length s", "shard %d ok/s" % a.shard, "shard %d failed/s" % a.shard,
                    "other shards ok/s"], table))
    for row in table:
        print("PHASE %s shard_ok_per_s=%s shard_failed_per_s=%s other_ok_per_s=%s"
              % (row[0], row[2], row[3], row[4]))

    if a.plot and mine:
        plt = get_plt()
        if plt:
            t0 = mine[0][0]
            fig, ax = plt.subplots(figsize=(11, 4.5))
            ax.plot([(t - t0) / 1000.0 for t, _, _ in mine], [ok * 1000.0 / bucket for _, ok, _ in mine],
                    lw=0.8, label="shard %d ok/s" % a.shard)
            if other_rows:
                ax.plot([(t - t0) / 1000.0 for t, _, _ in other_rows],
                        [ok * 1000.0 / bucket for _, ok, _ in other_rows], lw=0.8, label="other shards ok/s")
            for p in phases:
                x = (int(p["start_ms"]) - t0) / 1000.0
                ax.axvline(x, color="gray", ls="--", lw=0.8)
                ax.text(x, ax.get_ylim()[1] * 0.95, " " + p["phase"], fontsize=8, va="top")
            ax.set_xlabel("time (s)")
            ax.set_ylabel("successful ops/s")
            ax.legend(loc="lower right")
            fig.tight_layout()
            fig.savefig(a.plot, dpi=120)
            print("wrote %s" % a.plot)
    return 0


if __name__ == "__main__":
    sys.exit(main())
