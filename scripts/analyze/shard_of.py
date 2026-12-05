#!/usr/bin/env python3
"""Print the shard a key belongs to (same hash as Config::shard_of: 64-bit FNV-1a mod #shards).

usage: shard_of.py KEY NUM_SHARDS
"""
import sys


def fnv1a(data):
    h = 14695981039346656037
    for b in data:
        h ^= b
        h = (h * 1099511628211) & 0xFFFFFFFFFFFFFFFF
    return h


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    print(fnv1a(sys.argv[1].encode()) % int(sys.argv[2]))
