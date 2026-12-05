"""Shared helpers for the analysis scripts (python3 stdlib; matplotlib optional)."""
import csv
import statistics


def get_plt():
    """Return matplotlib.pyplot (Agg backend) or None if matplotlib is missing."""
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        return plt
    except ImportError:
        print("matplotlib not installed; skipping plot")
        return None


def read_timeline(path):
    """Parse a bench --timeline CSV (wall_ms,shard,ok,failed).

    Returns ({shard: [(wall_ms, ok, failed), ...] sorted}, bucket_ms)."""
    per_shard = {}
    with open(path) as f:
        for line in f:
            parts = line.strip().split(",")
            if len(parts) < 4:
                continue
            try:
                t, s, ok, failed = int(parts[0]), int(parts[1]), int(parts[2]), int(parts[3])
            except ValueError:
                continue  # header
            per_shard.setdefault(s, []).append((t, ok, failed))
    bucket = None
    for s in per_shard:
        per_shard[s].sort()
        rows = per_shard[s]
        for i in range(1, len(rows)):
            d = rows[i][0] - rows[i - 1][0]
            if d > 0 and (bucket is None or d < bucket):
                bucket = d
    return per_shard, (bucket or 100)


def read_csv_rows(path):
    """Read a CSV with a header row into a list of dicts (repeated headers skipped)."""
    rows = []
    with open(path) as f:
        reader = csv.reader(f)
        header = None
        for rec in reader:
            if not rec:
                continue
            if header is None or rec == header:
                header = rec
                continue
            rows.append(dict(zip(header, rec)))
    return rows


def fnum(x, default=float("nan")):
    try:
        return float(x)
    except (TypeError, ValueError):
        return default


def median(xs):
    xs = [x for x in xs if x == x]
    return statistics.median(xs) if xs else float("nan")


def percentile(xs, p):
    xs = sorted(xs)
    if not xs:
        return float("nan")
    k = (len(xs) - 1) * p / 100.0
    lo = int(k)
    hi = min(lo + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)


def md_table(header, rows):
    out = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    for r in rows:
        out.append("| " + " | ".join(str(c) for c in r) + " |")
    return "\n".join(out)


def fmt(x, nd=1):
    if isinstance(x, float):
        if x != x:
            return "-"
        return ("%%.%df" % nd) % x
    return str(x)
