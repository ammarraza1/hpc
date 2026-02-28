cat > /mnt/fsx/hpc-ray-etl/src/02_ray_etl_bars.py <<'PY'
import argparse, json, os, time
import numpy as np
import pandas as pd
import ray
import ray.data as rd

def compute_bars(df: pd.DataFrame) -> pd.DataFrame:
    """
    Input df columns (expected): ts_us, symbol_id, bid, ask, size, side, date
    Output: 1-second bars per (symbol_id, ts_s)
    """
    df = df.copy()

    # 1) Bucket timestamps to seconds
    df["ts_s"] = (df["ts_us"].astype("int64") // 1_000_000).astype("int64")

    # 2) Compute mid and spread
    bid = df["bid"].astype("float32")
    ask = df["ask"].astype("float32")
    df["mid"] = ((bid + ask) / 2.0).astype("float32")
    df["spread"] = (ask - bid).astype("float32")

    # Use float64 for weights/math stability
    size = df["size"].astype("float64")
    df["mid_x_size"] = df["mid"].astype("float64") * size

    # 3) Group and aggregate (no .apply)
    g = df.groupby(["symbol_id", "ts_s"], sort=False, observed=True)

    agg = g.agg(
        volume=("size", "sum"),
        mid_x_size_sum=("mid_x_size", "sum"),
        spread_mean=("spread", "mean"),
    ).reset_index()

    # 4) VWAP = sum(mid*size) / sum(size)
    agg["volume"] = agg["volume"].astype("int64")
    denom = agg["volume"].replace(0, np.nan).astype("float64")
    agg["vwap"] = (agg["mid_x_size_sum"] / denom).fillna(0.0).astype("float64")
    agg.drop(columns=["mid_x_size_sum"], inplace=True)

    # 5) 1-second returns (still batch-local)
    agg.sort_values(["symbol_id", "ts_s"], inplace=True, kind="mergesort")
    agg["vwap_ret_1s"] = (
        agg.groupby("symbol_id")["vwap"].pct_change().fillna(0.0).astype("float64")
    )

    return agg

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--in", dest="inp", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--ray_address", default=None, help="Ray head address, e.g. 10.x.x.x:6379")
    ap.add_argument("--parallelism", type=int, default=200)
    ap.add_argument("--block_size_mb", type=int, default=256)
    ap.add_argument("--limit_files", type=int, default=0, help="For smoke tests; 0 = all files")
    args = ap.parse_args()

    if args.ray_address:
        ray.init(address=args.ray_address)
    else:
        ray.init(
            include_dashboard=True,
            dashboard_host="127.0.0.1",
            dashboard_port=8265)

    t0 = time.time()

    ds = rd.read_parquet(
        args.inp,
        parallelism=args.parallelism,
        ray_remote_args={"num_cpus": 1},
    )

    if args.limit_files > 0:
        ds = ds.limit(args.limit_files * 1000)

    bars = ds.map_batches(
        compute_bars,
        batch_format="pandas",
        batch_size=None,
    )

    os.makedirs(args.out, exist_ok=True)
    bars.write_parquet(args.out)

    dt = time.time() - t0
    metrics = {
        "raw_path": args.inp,
        "curated_path": args.out,
        "elapsed_seconds": dt,
        "parallelism": args.parallelism,
        "block_size_mb": args.block_size_mb,
        "ray_nodes": len(ray.nodes()),
    }

    with open(os.path.join(args.out, "_run_metrics.json"), "w") as f:
        json.dump(metrics, f, indent=2)

    print(json.dumps(metrics, indent=2))
    print(f"Finished in {dt:.2f}s with parallelism={args.parallelism} (block_size_mb recorded={args.block_size_mb})")

    ray.shutdown()

if __name__ == "__main__":
    main()

PY