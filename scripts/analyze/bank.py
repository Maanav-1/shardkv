#!/usr/bin/env python3
"""Bank (cross-shard transaction) results table from bench bank --summary CSV.

usage: bank.py SUMMARY.csv [--plot OUT.png]
"""
import argparse
import sys

from skv_common import fmt, fnum, get_plt, md_table, read_csv_rows


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("summary")
    ap.add_argument("--plot")
    a = ap.parse_args()

    rows = [r for r in read_csv_rows(a.summary) if r.get("workload", "bank") == "bank"]
    if not rows:
        print("no bank rows found")
        return 1
    rows.sort(key=lambda r: (fnum(r["accounts"]), r.get("label", "")))
    table = []
    for r in rows:
        table.append([r.get("label", ""), r["accounts"], r["clients"], r["committed"], r["aborted"], r["timeouts"],
                      fmt(fnum(r["abort_rate"]) * 100, 1) + "%", fmt(fnum(r["commit_throughput"]), 0),
                      fmt(fnum(r["lat_p50_ms"]), 2), fmt(fnum(r["lat_p99_ms"]), 2),
                      fmt(fnum(r["cross_shard_frac"]) * 100, 0) + "%"])
        print("BANK accounts=%s abort_rate=%.4f commit_throughput=%.0f p99_ms=%s"
              % (r["accounts"], fnum(r["abort_rate"]), fnum(r["commit_throughput"]), r["lat_p99_ms"]))
    print(md_table(["label", "accounts", "clients", "committed", "aborted", "timeouts", "abort rate",
                    "commits/s", "p50 ms", "p99 ms", "cross-shard"], table))

    if a.plot:
        plt = get_plt()
        if plt:
            acc = [fnum(r["accounts"]) for r in rows]
            fig, ax1 = plt.subplots(figsize=(7, 4.5))
            ax1.plot(acc, [fnum(r["abort_rate"]) * 100 for r in rows], marker="o", color="tab:red",
                     label="abort rate")
            ax1.set_xscale("log")
            ax1.set_xlabel("number of accounts (contention decreases ->)")
            ax1.set_ylabel("abort rate (%)", color="tab:red")
            ax2 = ax1.twinx()
            ax2.plot(acc, [fnum(r["commit_throughput"]) for r in rows], marker="s", color="tab:blue",
                     label="commits/s")
            ax2.set_ylabel("committed txns/s", color="tab:blue")
            ax1.grid(alpha=0.3)
            fig.tight_layout()
            fig.savefig(a.plot, dpi=120)
            print("wrote %s" % a.plot)
    return 0


if __name__ == "__main__":
    sys.exit(main())
