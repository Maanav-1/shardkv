#!/usr/bin/env python3
"""Failover time per leader kill, from a bench timeline and the kill log.

usage: failover.py TIMELINE.csv KILLS.csv [--shard 0] [--min-gap-ms 50]
                   [--csv OUT.csv] [--plot OUT.png]

KILLS.csv columns: kill,node,kill_ms,kill_done_ms (wall-clock ms; kill_done_ms =
when the kill command returned, which matters when it ran over ssh).

Failover time of one kill = length of the availability gap it caused on the
shard: from the start of the first run of zero-success buckets (at least
--min-gap-ms long) that begins between the kill command and shortly after it,
to the first bucket with a successful operation after that run. In other words
the gap between the last successful bucket before the kill and the first
successful one after it (resolution: one timeline bucket).
"""
import argparse
import sys

from skv_common import get_plt, md_table, percentile, read_csv_rows, read_timeline


def find_gap(rows, bucket, kill_ms, kill_done_ms, min_gap_ms, slack_ms=1000):
    """rows: sorted [(t, ok, failed)]. Returns (gap_start, recover_t) or None."""
    lo = kill_ms - bucket
    hi = kill_done_ms + slack_ms
    i = 0
    n = len(rows)
    while i < n and rows[i][0] < lo:
        i += 1
    while i < n and rows[i][0] <= hi:
        if rows[i][1] == 0:
            j = i
            while j < n and rows[j][1] == 0:
                j += 1
            if (j - i) * bucket >= min_gap_ms:
                if j >= n:
                    return rows[i][0], None  # never recovered within the timeline
                return rows[i][0], rows[j][0]
            i = j
        else:
            i += 1
    return None


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("timeline")
    ap.add_argument("kills")
    ap.add_argument("--shard", type=int, default=0)
    ap.add_argument("--min-gap-ms", type=int, default=50)
    ap.add_argument("--csv")
    ap.add_argument("--plot")
    a = ap.parse_args()

    per_shard, bucket = read_timeline(a.timeline)
    rows = per_shard.get(a.shard, [])
    if not rows:
        print("no timeline rows for shard %d" % a.shard)
        return 1
    kills = read_csv_rows(a.kills)
    results = []
    for k in kills:
        kill_ms = int(k["kill_ms"])
        done_ms = int(k.get("kill_done_ms") or kill_ms)
        g = find_gap(rows, bucket, kill_ms, done_ms, a.min_gap_ms)
        if g is None:
            results.append((k["kill"], k["node"], kill_ms, None, None, None))
        else:
            start, rec = g
            gap = (rec - start) if rec is not None else None
            since_kill = (rec - kill_ms) if rec is not None else None
            results.append((k["kill"], k["node"], kill_ms, start, gap, since_kill))

    table = []
    for kill, node, kill_ms, start, gap, since_kill in results:
        table.append([kill, node, kill_ms,
                      "-" if gap is None else gap,
                      "-" if since_kill is None else since_kill])
    print("timeline bucket = %d ms, shard %d, %d kills" % (bucket, a.shard, len(results)))
    print(md_table(["kill", "killed node", "kill wall ms", "failover gap ms", "kill -> first success ms"], table))
    gaps = [r[4] for r in results if r[4] is not None]
    no_gap = sum(1 for r in results if r[3] is None)
    unrecovered = sum(1 for r in results if r[3] is not None and r[4] is None)
    print()
    if gaps:
        print("FAILOVER_N: %d" % len(gaps))
        print("FAILOVER_MEDIAN_MS: %.0f" % percentile(gaps, 50))
        print("FAILOVER_P90_MS: %.0f" % percentile(gaps, 90))
        print("FAILOVER_MAX_MS: %.0f" % max(gaps))
        print("FAILOVER_MIN_MS: %.0f" % min(gaps))
    else:
        print("FAILOVER_N: 0")
    if no_gap:
        print("NOTE: %d kill(s) caused no gap >= %d ms (failover faster than that, or no load on the shard)"
              % (no_gap, a.min_gap_ms))
    if unrecovered:
        print("WARNING: %d kill(s) never recovered before the end of the timeline" % unrecovered)

    if a.csv:
        with open(a.csv, "w") as f:
            f.write("kill,node,kill_ms,gap_start_ms,failover_ms,kill_to_success_ms\n")
            for r in results:
                f.write(",".join("" if x is None else str(x) for x in r) + "\n")

    if a.plot:
        plt = get_plt()
        if plt:
            t0 = rows[0][0]
            agg = max(1, 100 // bucket)  # plot 100 ms bins for readability
            xs, ys = [], []
            for i in range(0, len(rows) - agg + 1, agg):
                xs.append((rows[i][0] - t0) / 1000.0)
                ys.append(sum(r[1] for r in rows[i:i + agg]) * 1000.0 / (agg * bucket))
            fig, axes = plt.subplots(2, 1, figsize=(11, 7))
            ax = axes[0]
            ax.plot(xs, ys, lw=0.6)
            for r in results:
                ax.axvline((r[2] - t0) / 1000.0, color="red", lw=0.8, alpha=0.6)
            ax.set_xlabel("time (s)")
            ax.set_ylabel("shard %d successful ops/s (%d ms bins)" % (a.shard, agg * bucket))
            ax.set_title("Shard %d throughput; red lines = leader kill -9" % a.shard)
            ax = axes[1]
            if gaps:
                ax.hist(gaps, bins=min(20, max(5, len(gaps))))
            ax.set_xlabel("failover time (ms)")
            ax.set_ylabel("# kills")
            fig.tight_layout()
            fig.savefig(a.plot, dpi=120)
            print("wrote %s" % a.plot)
    return 0


if __name__ == "__main__":
    sys.exit(main())
