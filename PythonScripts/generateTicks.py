cat > /mnt/fsx/hpc-ray-etl/src/01_generate_ticks.py <<'PY'
import argparse
import os
import time
import json
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq


def make_chunk(
    rng: np.random.Generator,
    n: int,
    symbols: int,
    base_ts_us: int,
    symbol_dtype=np.int32,
):
    """
    Create one chunk of synthetic ticks in NumPy arrays, then convert to Arrow.
    Designed to keep peak memory bounded.
    """

    # Timestamp: monotonic-ish within chunk
    # Add small jitter so multiple ticks can share same second
    ts_us = base_ts_us + np.arange(n, dtype=np.int64) * 1000  # 1ms spacing
    ts_us = ts_us + rng.integers(0, 500, size=n, dtype=np.int64)

    # symbol_id in [0, symbols)
    symbol_id = rng.integers(0, symbols, size=n, dtype=symbol_dtype)

    # Prices
    # Use float32 for space; generate a "mid" and derive bid/ask
    mid = rng.lognormal(mean=3.5, sigma=0.2, size=n).astype(np.float32)  # ~30-60 range typical
    spread = rng.uniform(0.001, 0.02, size=n).astype(np.float32)
    bid = (mid - spread / 2).astype(np.float32)
    ask = (mid + spread / 2).astype(np.float32)

    # Size/side
    size = rng.integers(1, 500, size=n, dtype=np.int32)
    side = rng.integers(0, 2, size=n, dtype=np.int8)  # 0/1

    # Date as YYYYMMDD int (cheap, no timezone issues)
    # If you want a real date column later, derive from ts_us in ETL.
    date = np.full(n, 20260114, dtype=np.int32)

    # Build Arrow arrays (zero-copy where possible)
    arrays = [
        pa.array(ts_us, type=pa.int64()),
        pa.array(symbol_id, type=pa.int32()),
        pa.array(bid, type=pa.float32()),
        pa.array(ask, type=pa.float32()),
        pa.array(size, type=pa.int32()),
        pa.array(side, type=pa.int8()),
        pa.array(date, type=pa.int32()),
    ]
    names = ["ts_us", "symbol_id", "bid", "ask", "size", "side", "date"]
    return pa.Table.from_arrays(arrays, names=names)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True, help="Output directory (Parquet dataset)")
    ap.add_argument("--rows", type=int, required=True, help="Total rows to generate")
    ap.add_argument("--symbols", type=int, default=2000, help="Number of symbols")
    ap.add_argument("--rows_per_file", type=int, default=5_000_000, help="Rows per parquet file (streaming chunk)")
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--compression", default="zstd", choices=["zstd", "snappy", "gzip", "none"])
    ap.add_argument("--row_group_size", type=int, default=250_000, help="Parquet row group size")
    ap.add_argument("--overwrite", action="store_true", help="Delete output dir if it exists")
    args = ap.parse_args()

    out = args.out
    if args.overwrite and os.path.exists(out):
        # Be careful; FSx rm -rf can be costly if directory is huge.
        # Only use overwrite at the start of experiments.
        for root, dirs, files in os.walk(out, topdown=False):
            for f in files:
                os.remove(os.path.join(root, f))
            for d in dirs:
                os.rmdir(os.path.join(root, d))
        os.rmdir(out)

    os.makedirs(out, exist_ok=True)

    rng = np.random.default_rng(args.seed)
    total = int(args.rows)
    rows_per_file = int(args.rows_per_file)
    if rows_per_file <= 0:
        raise ValueError("--rows_per_file must be > 0")

    compression = None if args.compression == "none" else args.compression

    # Basic schema (helps parquet writer)
    schema = pa.schema(
        [
            ("ts_us", pa.int64()),
            ("symbol_id", pa.int32()),
            ("bid", pa.float32()),
            ("ask", pa.float32()),
            ("size", pa.int32()),
            ("side", pa.int8()),
            ("date", pa.int32()),
        ]
    )

    t0 = time.time()
    written = 0
    file_idx = 0

    # Use a base timestamp in microseconds
    base_ts_us = 1700000000000000  # arbitrary fixed epoch-ish value

    while written < total:
        n = min(rows_per_file, total - written)

        # Create chunk table
        table = make_chunk(rng, n, args.symbols, base_ts_us + written * 1000)

        # Ensure schema is stable (important for dataset reads)
        if table.schema != schema:
            table = table.cast(schema)

        # Write one parquet file per chunk
        path = os.path.join(out, f"part-{file_idx:06d}.parquet")
        pq.write_table(
            table,
            path,
            compression=compression,
            use_dictionary=True,
            row_group_size=args.row_group_size,
            write_statistics=True,
        )

        written += n
        file_idx += 1

        if file_idx % 5 == 0:
            elapsed = time.time() - t0
            rps = written / max(elapsed, 1e-9)
            print(f"progress: files={file_idx} rows={written}/{total} rps={rps:,.0f}", flush=True)

    dt = time.time() - t0
    metrics = {
        "out": out,
        "rows": total,
        "symbols": args.symbols,
        "rows_per_file": rows_per_file,
        "files": file_idx,
        "compression": args.compression,
        "row_group_size": args.row_group_size,
        "elapsed_seconds": dt,
        "rows_per_second": total / max(dt, 1e-9),
    }
    with open(os.path.join(out, "_gen_metrics.json"), "w") as f:
        json.dump(metrics, f, indent=2)

    print(json.dumps(metrics, indent=2), flush=True)


if __name__ == "__main__":
    main()
PY