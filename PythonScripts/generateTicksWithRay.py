import argparse, os, time
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import ray

# ---------- Worker ----------
@ray.remote
def gen_and_write_part(
    out_dir: str,
    part_idx: int,
    start_row: int,
    nrows: int,
    symbols: int,
    seed: int,
    base_epoch_us: int,
    duration_us: int,
    row_group_size: int = 512_000,
):
    rng = np.random.default_rng(seed)

    # Generate columns (Arrow-friendly dtypes)
    sym_id = rng.integers(0, symbols, size=nrows, dtype=np.int32)

    ts_delta = rng.integers(0, duration_us, size=nrows, dtype=np.int64)
    ts_us = (base_epoch_us + ts_delta).astype(np.int64)

    mid = rng.normal(100.0, 25.0, size=nrows).astype(np.float32)
    spread = rng.uniform(0.01, 0.10, size=nrows).astype(np.float32)
    bid = np.round(mid - spread / 2.0, 4).astype(np.float32)
    ask = np.round(mid + spread / 2.0, 4).astype(np.float32)

    size = rng.integers(1, 5000, size=nrows, dtype=np.int32)
    side = rng.integers(0, 2, size=nrows, dtype=np.int8)  # 0/1 instead of "B"/"S"

    # Keep date as a constant column; derive from base_epoch_us to stay deterministic
    import datetime as _dt
    date_str = _dt.datetime.fromtimestamp(base_epoch_us / 1_000_000, tz=_dt.timezone.utc).strftime("%Y-%m-%d")

    # Build Arrow table directly (no pandas)
    table = pa.table(
        {
            "ts_us": pa.array(ts_us, type=pa.int64()),
            "symbol_id": pa.array(sym_id, type=pa.int32()),
            "bid": pa.array(bid, type=pa.float32()),
            "ask": pa.array(ask, type=pa.float32()),
            "size": pa.array(size, type=pa.int32()),
            "side": pa.array(side, type=pa.int8()),
            "date": pa.array([date_str] * nrows, type=pa.string()),
        }
    )

    # Optional: dictionary-encode date (small cardinality → nice win)
    table = table.set_column(
        table.schema.get_field_index("date"),
        "date",
        table["date"].dictionary_encode(),
    )

    path = os.path.join(out_dir, f"part-{part_idx:05d}.parquet")

    pq.write_table(
        table,
        path,
        compression="snappy",
        use_dictionary=True,        # dictionary encode where beneficial
        write_statistics=False,      # often speeds up writes
        row_group_size=row_group_size,
    )

    return path, nrows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", type=str, default=r'C:\Users\ammar\OneDrive\Documents\SelfStudy\pcs\venv_pcs\data\tick_data')
    ap.add_argument("--rows", type=int, default=20_000_000)
    ap.add_argument("--parts", type=int, default=16)          # tune this
    ap.add_argument("--symbols", type=int, default=2000)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--workers", type=int, default=0)          # 0 => auto
    ap.add_argument("--row_group", type=int, default=512_000)  # tune this
    args = ap.parse_args()

    os.makedirs(args.out, exist_ok=True)

    # Base timestamp (epoch microseconds)
    # Use today's date at 08:30 UTC as the base timestamp
    import datetime
    today = datetime.datetime.now(tz=datetime.timezone.utc).date()
    base_dt = datetime.datetime(today.year, today.month, today.day, 8, 30, 0, tzinfo=datetime.timezone.utc)
    base_epoch_us = int(base_dt.timestamp() * 1_000_000)

    # duration: 6.5 hours in microseconds
    duration_us = int(23_400_000_000)  # 6.5h in us

    # Ray local init
    if args.workers and args.workers > 0:
        ray.init(num_cpus=args.workers, ignore_reinit_error=True, log_to_driver=False)
        workers = args.workers
    else:
        ray.init(ignore_reinit_error=True,
                 log_to_driver=False,
                 include_dashboard=True,
                 dashboard_host="127.0.0.1",
                 dashboard_port=8265)
        workers = int(ray.available_resources().get("CPU", 1))

    # For NVMe + modern CPU: start with workers ~= logical CPUs, but cap if needed.
    # Avoid too many files: parts should not be wildly larger than workers.
    rows = args.rows
    parts = args.parts
    part_size = (rows + parts - 1) // parts

    t0 = time.time()
    tasks = []
    for i in range(parts):
        s = i * part_size
        e = min((i + 1) * part_size, rows)
        if s >= e:
            break
        n = e - s
        # Make each part deterministic but different
        part_seed = args.seed + i * 10_000
        tasks.append(
            gen_and_write_part.remote(
                args.out, i, s, n, args.symbols, part_seed, base_epoch_us, duration_us, args.row_group
            )
        )

    results = ray.get(tasks)
    total = sum(n for _, n in results)
    dt = time.time() - t0

    print(f"Wrote {total:,} rows to {args.out} in {dt:.2f}s using {len(results)} files with {workers} Ray workers")


if __name__ == "__main__":
    main()
