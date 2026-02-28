# cat > /mnt/fsx/hpc-ray-etl/src/03_quality_check.py <<'PY'
# triggered via following command:
# python /mnt/fsx/hpc-ray-etl/src/03_quality_check.py \
#   --path /mnt/fsx/hpc-ray-etl/curated/bars_run2 \
#   --sample_files 50 \
#   --sample_rows_per_file 5000
import argparse
import json
import os
from typing import Dict, List, Tuple

import pyarrow as pa
import pyarrow.parquet as pq


REQUIRED_COLS = {
    "symbol", "ts_s", "volume", "vwap", "spread_mean", "vwap_ret_1s"
}

# Optional: expected Arrow types (relaxed: allow int32/int64 etc. by not being too strict)
# You can tighten later if you want.
EXPECTED_TYPES = {
    "symbol": pa.string(),
    # ts_s often int64
    # volume int64
    # vwap float64
    # spread_mean float32/float64
    # vwap_ret_1s float64
}


def human_bytes(n: int) -> str:
    units = ["B", "KiB", "MiB", "GiB", "TiB"]
    x = float(n)
    for u in units:
        if x < 1024.0:
            return f"{x:.2f}{u}"
        x /= 1024.0
    return f"{x:.2f}PiB"


def list_parquet_files(path: str) -> List[str]:
    ds = pq.ParquetDataset(path)  # simple and reliable for directory of parquet files
    return list(ds.files)


def schema_signature(schema: pa.Schema) -> Tuple[Tuple[str, str], ...]:
    # Stable signature (name, type)
    return tuple((f.name, str(f.type)) for f in schema)


def read_schema(path: str) -> pa.Schema:
    return pq.ParquetFile(path).schema_arrow


def sample_rows_from_file(path: str, columns: List[str], nrows: int) -> "pa.Table":
    # Read only needed columns; for speed, just the first row group is typically enough for smoke tests.
    pf = pq.ParquetFile(path)
    if pf.num_row_groups == 0:
        return pa.table({c: [] for c in columns})
    # Read row group 0 only, then slice
    t = pf.read_row_group(0, columns=columns)
    if t.num_rows > nrows:
        t = t.slice(0, nrows)
    return t


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--path", required=True)
    ap.add_argument("--sample_files", type=int, default=10,
                    help="How many parquet files to sample for data checks (default: 10).")
    ap.add_argument("--sample_rows_per_file", type=int, default=5000,
                    help="Rows to sample from each sampled file (default: 5000).")
    args = ap.parse_args()

    base_path = args.path
    files = list_parquet_files(base_path)
    if not files:
        raise SystemExit(f"No parquet files found in {base_path}")

    # Basic size stats
    sizes = []
    for f in files:
        try:
            sizes.append(os.path.getsize(f))
        except OSError:
            sizes.append(0)
    total_size = sum(sizes)

    # Check schema for all files (metadata only)
    first_schema = read_schema(files[0])
    first_cols = set(first_schema.names)
    missing_required = sorted(REQUIRED_COLS - first_cols)
    if missing_required:
        raise SystemExit(f"Missing required cols in first file schema: {missing_required}")

    sig0 = schema_signature(first_schema)
    inconsistent = 0
    inconsistent_examples = []
    for f in files[1:]:
        s = read_schema(f)
        if schema_signature(s) != sig0:
            inconsistent += 1
            if len(inconsistent_examples) < 5:
                inconsistent_examples.append({
                    "file": f,
                    "schema": [(name, str(dtype)) for name, dtype in zip(s.names, s.types)]
                })

    # Sample across multiple files (lightweight)
    sample_k = min(max(args.sample_files, 1), len(files))
    sample_targets = files[:sample_k]  # deterministic; you can randomize later if desired

    cols_to_read = sorted(REQUIRED_COLS)
    total_sample_rows = 0

    # Accumulate a small pandas frame for simple checks
    import pandas as pd  # local import to keep top minimal

    frames = []
    for f in sample_targets:
        t = sample_rows_from_file(f, columns=cols_to_read, nrows=args.sample_rows_per_file)
        if t.num_rows == 0:
            continue
        total_sample_rows += t.num_rows
        frames.append(t.to_pandas())

    if not frames:
        raise SystemExit("Could not read any sample rows (empty row groups?)")

    sample = pd.concat(frames, ignore_index=True)

    # Sanity checks
    errors = []

    # Required columns exist (already checked, but keep defensive)
    for c in REQUIRED_COLS:
        if c not in sample.columns:
            errors.append(f"Missing required column in sample: {c}")

    # Basic numeric sanity
    if (sample["volume"] < 0).any():
        errors.append("Negative volume detected")
    if sample["vwap"].isna().any():
        errors.append("NaN vwap detected")
    if (sample["spread_mean"] < 0).any():
        errors.append("Negative spread_mean detected")

    # A couple of “practical” ETL invariants (non-fatal if you prefer; currently fatal)
    if (sample["ts_s"] < 0).any():
        errors.append("Negative ts_s detected")

    # vwap_ret_1s can be extreme if vwap~0; still, NaN is generally a bug
    if sample["vwap_ret_1s"].isna().any():
        errors.append("NaN vwap_ret_1s detected")

    if errors:
        raise SystemExit("QUALITY_CHECK_FAILED:\n- " + "\n- ".join(errors))

    # Output report
    out = {
        "path": base_path,
        "files": len(files),
        "total_size_bytes": int(total_size),
        "total_size_human": human_bytes(int(total_size)),
        "schema_ok": True,
        "schema_inconsistent_files": int(inconsistent),
        "schema_inconsistent_examples": inconsistent_examples,
        "sample_files_checked": int(sample_k),
        "sample_rows_checked": int(total_sample_rows),
        "min_file_size_bytes": int(min(sizes)) if sizes else None,
        "max_file_size_bytes": int(max(sizes)) if sizes else None,
        "avg_file_size_bytes": int(total_size / len(sizes)) if sizes else None,
    }

    os.makedirs("/mnt/fsx/hpc-ray-etl/quality", exist_ok=True)
    out_name = f"quality_{os.path.basename(base_path)}.json"
    out_path = os.path.join("/mnt/fsx/hpc-ray-etl/quality", out_name)

    with open(out_path, "w") as f:
        json.dump(out, f, indent=2)

    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
# PY