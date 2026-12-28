#!/usr/bin/env python3
"""Find the highest throughput that each broker can sustain, one broker at a time.

    harness/setup-omb.sh                 # once, and harness/setup-redpanda.sh
    harness/throughput.py                # all five, about two hours
    harness/throughput.py --target kafka --target rusty
    harness/throughput.py --in-memory    # without the limits of the drive

The broker runs in a systemd service with 8 CPUs and 16 GB of memory, page cache included, and the load generator
in another one with the remaining CPUs. The rate goes up until producers or consumers cannot follow, and is then
narrowed down. All brokers then run again at their highest rate, as a single run can be lucky.

Besides the rate this shows what each side used. A broker with CPUs to spare was held up by something else: the
load generator, or the drive.

With --in-memory, the data is in /dev/shm. It gets 12 GB there in addition to the memory of the broker. Flushing does
nothing then, and direct I/O makes no sense, so the variants of the brokers for these are left out.
"""

import argparse
import atexit
import json
import os
import shutil
import statistics
import time
from pathlib import Path

from bench import wait_until_quiet
from omb import OMB, PAYLOADS, WORKLOADS, TooSlow, measure, power_profile
from targets import RUN, Target, count

TARGETS = ("kafka", "rusty", "rusty-direct", "redpanda", "redpanda-no-flush")
IN_MEMORY = ("kafka", "rusty", "redpanda")
WORKLOADS["limit"] = dict(topics=1, partitions=16, clients=8, rate=None)
SHOWN = ("publish p50, ms", "publish p99, ms", "publish p99.9, ms", "peak memory, MiB", "CPUs of the broker",
         "CPUs of the clients", "written to the drive, MB/s")


def keeps_up(result, rate):
    """Whether producers and consumers followed. `rate` is in 1000/s."""
    return (result["published, 1000/s"] >= 0.98 * rate and result["consumed, 1000/s"] >= 0.98 * rate
            and result["publish errors, 1/s"] == 0)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--target", choices=TARGETS, action="append")
    parser.add_argument("--cpus", default="0-7", help="for the broker")
    parser.add_argument("--memory", default="16G", help="for the broker")
    parser.add_argument("--client-cpus", default=f"8-{os.cpu_count() - 1}")
    parser.add_argument("--client-memory", default="14G")
    parser.add_argument("--start", type=int, default=200, help="first rate, in 1000 records per second")
    parser.add_argument("--record-bytes", type=int, choices=PAYLOADS, default=1024)
    parser.add_argument("--highest", type=int, default=6400, help="do not try more than this")
    parser.add_argument("--precision", type=float, default=0.1, help="when to stop narrowing down")
    parser.add_argument("--repeat", type=int, default=2, help="more runs at the highest rate")
    parser.add_argument("--segment-mb", type=int, help="256 by default, or 64 in memory")
    parser.add_argument("--in-memory", action="store_true", help="keep the data in /dev/shm")
    parser.add_argument("--max-busy", type=float, default=0.1, help="CPU share other programs may use")
    parser.add_argument("--wait", type=float, default=5, help="minutes to wait for a quiet machine")
    args = parser.parse_args()
    if not (OMB / "benchmark-framework/target/dependency").exists():
        raise SystemExit("run harness/setup-omb.sh first")
    if int(args.cpus.split("-")[1]) >= int(args.client_cpus.split("-")[0]):
        raise SystemExit("the CPUs of the broker must come before those of the clients")
    Target.cpus, Target.memory = args.cpus, args.memory
    args.segment_mb = args.segment_mb or (64 if args.in_memory else 256)
    if args.in_memory:
        Target.data_root, Target.storage_memory = Path("/dev/shm/rusty-kafka-bench"), "12G"
        Target.data_root.mkdir()
        atexit.register(shutil.rmtree, Target.data_root, ignore_errors=True)
    profile = power_profile()
    kept = RUN / "throughput-results" / time.strftime("%Y-%m-%d-%H%M")
    kept.mkdir(parents=True)
    print(f"raw results: {kept}\npower profile: {profile}\nbroker: CPUs {args.cpus}, {args.memory}; "
          f"data in {Target.data_root}; "
          f"clients: CPUs {args.client_cpus}, {args.client_memory}; records of {args.record_bytes} bytes", flush=True)
    tried = []

    def follows(name, rate):
        wait_until_quiet(args.max_busy, args.wait)
        entry = dict(target=name, rate=rate)

        def once():
            return measure(name, "limit", kept / f"{len(tried):03}-{name}-{rate}.json", profile, args.segment_mb,
                           client=(args.client_cpus, args.client_memory), rate=rate * 1000,
                           record_bytes=args.record_bytes)

        try:
            try:
                result = once()
            except TooSlow:
                raise
            except RuntimeError as e:
                # Says nothing about the throughput. A second time ends the whole benchmark.
                print(f"{name} at {rate}: again, because of: {e}", flush=True)
                result = once()
            entry |= dict(result, ok=keeps_up(result, rate))
            text = ", ".join(f"{k} {v:.4g}" for k, v in result.items())
        except TooSlow as e:
            entry |= dict(ok=False, error=str(e))
            text = f"FAILED, {e}"
        tried.append(entry)
        (kept / "all.json").write_text(json.dumps(tried, indent=1))
        print(f"{name} at {rate}: {'keeps up' if entry['ok'] else 'TOO MUCH'}: {text}", flush=True)
        return entry["ok"]

    def search(name):
        good, bad, rate = 0, None, args.start
        while bad is None and rate <= args.highest:
            if follows(name, rate):
                good, rate = rate, rate * 2
            else:
                bad = rate
        while bad and bad - good > max(args.precision * good, 10):
            rate = (good + bad) // 2
            if follows(name, rate):
                good = rate
            else:
                bad = rate
        return good

    names = args.target or list(IN_MEMORY if args.in_memory else TARGETS)
    best = {name: search(name) for name in names}
    for i in range(args.repeat):
        for name in names if i % 2 else names[::-1]:
            if best[name]:
                follows(name, best[name])
    print(f"\n{'':28}" + "".join(f"{n:>26}" for n in names))
    print(f"{'highest rate, 1000/s':28}" + "".join(f"{best[n]:>26}" for n in names))
    runs = {n: [t for t in tried if t["target"] == n and t["rate"] == best[n]] for n in names}
    print(f"{'kept up':28}" + "".join(f"{sum(t['ok'] for t in runs[n])} of {len(runs[n])}".rjust(26) for n in names))
    for metric in SHOWN:
        cells = []
        for name in names:
            values = [t[metric] for t in runs[name] if metric in t]
            cells.append(f"{statistics.median(values):.4g} ({min(values):.4g}-{max(values):.4g})" if values else "-")
        print(f"{metric:28}" + "".join(f"{c:>26}" for c in cells))
    print(f"\nThe broker has {count(args.cpus)} CPUs, and the clients {count(args.client_cpus)}.")


if __name__ == "__main__":
    main()
