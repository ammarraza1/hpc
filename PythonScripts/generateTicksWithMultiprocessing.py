#!/usr/bin/env python3
"""
Generate synthetic tick/quote-like data and write Parquet parts in parallel using Python multiprocessing.

Design goals (for fair-ish comparison vs Ray on a single machine + local NVMe):
- Generate + write per-part inside each worker (no giant global DataFrame).
- Build Arrow Tables directly (avoid pandas object overhead).
- Control parallelism (num workers) and output sharding (num parts).
- Use Snappy compression, dictionary encoding where beneficial, and tunable row-group size.

Example:
  python gen_nvme_mp.py --out /mnt/nvme/quotes --rows 20000000 --parts 64 --workers 16

On Windows:
  python gen_nvme_mp.py --out D:\\data\\quotes --rows 20000000 --parts 64 --workers 16
"""

from __future__ import annotations

import argparse
import datetime as dt
import os
import time
from dataclasses import dataclass
from multiprocessing import get_context
from typing import Iterable, List, Tuple

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq


@dataclass(frozen=True)
class PartJob:
    out_dir: str
    part_idx: int
    nrows: int
    symbols: int
    seed: int
    base_epoch_us: int
    duration_us: int
    row_group_size: int


def _gen_and_write_part(job: PartJob) -> Tuple[str, int]:
    """
    Worker function: generate one part and write to part-xxxxx.parquet.
    Returns (path, nrows).
    """
    rng = np.random.default_rng(job.seed)

    # Columns (Arrow-friendly dtypes)
    sym_id = rng.integers(0, job.symbols, size=job.nrows, dtype=np.int32)

    ts_delta = rng.integers(0, job.duration_us, size=job.nrows, dtype=np.int64)
    ts_us = (job.base_epoch_us + ts_delta).astype(np.int64)

    mid = rng.normal(100.0, 25.0, size=job.nrows).astype(np.float32)
    spread = rng.uniform(0.01, 0.10, size=job.nrows).astype(np.float32)
    bid = np.round(mid - spread / 2.0, 4).astype(np.float32)
    ask = np.round(mid + spread / 2.0, 4).astype(np.float32)

    size = rng.integers(1, 5000, size=job.nrows, dtype=np.int32)
    side = rng.integers(0, 2, size=job.nrows, dtype=np.int8)  # 0/1 instead of "B"/"S"

    # Constant date, dictionary encoded — derive from base_epoch_us for determinism
    import datetime as _dt
    date_str = _dt.datetime.fromtimestamp(job.base_epoch_us / 1_000_000, tz=_dt.timezone.utc).strftime("%Y-%m-%d")
    date_arr = pa.array([date_str] * job.nrows, type=pa.string()).dictionary_encode()

    table = pa.table(
        {
            "ts_us": pa.array(ts_us, type=pa.int64()),
            "symbol_id": pa.array(sym_id, type=pa.int32()),
            "bid": pa.array(bid, type=pa.float32()),
            "ask": pa.array(ask, type=pa.float32()),
            "size": pa.array(size, type=pa.int32()),
            "side": pa.array(side, type=pa.int8()),
            "date": date_arr,
        }
    )

    path = os.path.join(job.out_dir, f"part-{job.part_idx:05d}.parquet")

    pq.write_table(
        table,
        path,
        compression="snappy",
        use_dictionary=True,
        write_statistics=False,      # often improves write speed
        row_group_size=job.row_group_size,
    )
    return path, job.nrows


def _iter_jobs(
    out_dir: str,
    rows: int,
    parts: int,
    symbols: int,
    seed: int,
    base_epoch_us: int,
    duration_us: int,
    row_group_size: int,
) -> Iterable[PartJob]:
    part_size = (rows + parts - 1) // parts
    for i in range(parts):
        s = i * part_size
        e = min((i + 1) * part_size, rows)
        if s >= e:
            break
        n = e - s
        part_seed = seed + i * 10_000
        yield PartJob(
            out_dir=out_dir,
            part_idx=i,
            nrows=n,
            symbols=symbols,
            seed=part_seed,
            base_epoch_us=base_epoch_us,
            duration_us=duration_us,
            row_group_size=row_group_size,
        )


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--rows", type=int, default=200_000_000, help="Total rows to generate")
    ap.add_argument("--parts", type=int, default=128, help="Number of output Parquet files (~parts)")
    ap.add_argument("--symbols", type=int, default=2000, help="Number of unique symbols")
    ap.add_argument("--seed", type=int, default=7, help="RNG seed (deterministic output)")
    ap.add_argument("--workers", type=int, default=0, help="Number of worker processes (0 => os.cpu_count())")
    ap.add_argument("--row_group", type=int, default=512_000, help="Parquet row group size")
    ap.add_argument(
        "--mp_ctx",
        choices=["spawn", "forkserver", "fork"],
        default="spawn" if os.name == "nt" else "forkserver",
        help="Multiprocessing start method. Windows must use spawn.",
    )
    args = ap.parse_args()

    os.makedirs(args.out, exist_ok=True)

    # Use today's date at 08:30 UTC as the base timestamp
    import datetime
    today = datetime.datetime.now(tz=datetime.timezone.utc).date()
    base_dt = datetime.datetime(today.year, today.month, today.day, 8, 30, 0, tzinfo=datetime.timezone.utc)
    base_epoch_us = int(base_dt.timestamp() * 1_000_000)

    # Match your prior script: 6.5 hours in microseconds (approx)
    duration_us = int(23_400_000_000)  # 6.5h in us

    workers = args.workers if args.workers > 0 else (os.cpu_count() or 1)

    # Use a context explicitly so you can align behavior across OSes and compare fairly with Ray.
    ctx = get_context(args.mp_ctx)

    # Build jobs up front (small objects only; no big data transfers).
    jobs: List[PartJob] = list(
        _iter_jobs(
            out_dir=args.out,
            rows=args.rows,
            parts=args.parts,
            symbols=args.symbols,
            seed=args.seed,
            base_epoch_us=base_epoch_us,
            duration_us=duration_us,
            row_group_size=args.row_group,
        )
    )

    t0 = time.time()
    # chunksize: higher reduces scheduling overhead; keep modest to avoid stragglers
    chunksize = max(1, len(jobs) // (workers * 4) if workers > 0 else 1)

    with ctx.Pool(processes=workers, maxtasksperchild=20) as pool:
        results = pool.map(_gen_and_write_part, jobs, chunksize=chunksize)

    total_rows = sum(n for _, n in results)
    elapsed = time.time() - t0

    print(
        f"Wrote {total_rows:,} rows to {args.out} in {elapsed:.2f}s "
        f"using {len(results)} files with {workers} worker processes (mp_ctx={args.mp_ctx})"
    )


if __name__ == "__main__":
    main()
