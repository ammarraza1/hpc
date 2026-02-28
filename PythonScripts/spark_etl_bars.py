cat > /mnt/fsx/hpc-spark-etl/src/02_spark_etl_bars.py <<'PY'
import argparse, json, os, time
from pyspark.sql import SparkSession, functions as F, Window

def human_bytes(n: int) -> str:
    units = ["B","KiB","MiB","GiB","TiB"]
    x = float(n)
    for u in units:
        if x < 1024 or u == units[-1]:
            return f"{x:.2f}{u}"
        x /= 1024
    return f"{x:.2f}TiB"

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--in", dest="inp", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--run_id", default=None)
    ap.add_argument("--shuffle_partitions", type=int, default=256)
    ap.add_argument("--max_partition_mb", type=int, default=256)
    ap.add_argument("--eventlog_dir", default="/mnt/fsx/hpc-spark-etl/spark-eventlog")
    args = ap.parse_args()

    run_id = args.run_id or str(int(time.time()))
    os.makedirs(args.eventlog_dir, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName(f"spark-etl-bars-{run_id}")
        .config("spark.sql.shuffle.partitions", str(args.shuffle_partitions))
        .config("spark.sql.files.maxPartitionBytes", str(args.max_partition_mb * 1024 * 1024))
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", args.eventlog_dir)
        .getOrCreate()
    )

    sc = spark.sparkContext

    # ---- input sizing (from Hadoop FS listing) ----
    jvm = sc._jvm
    hconf = sc._jsc.hadoopConfiguration()
    Path = jvm.org.apache.hadoop.fs.Path
    fs = Path(args.inp).getFileSystem(hconf)

    def list_status_bytes(p: str) -> int:
        it = fs.listFiles(Path(p), True)
        total = 0
        while it.hasNext():
            st = it.next()
            if st.isFile():
                total += st.getLen()
        return int(total)

    input_bytes = list_status_bytes(args.inp)

    # ---- print run header for reproducibility ----
    conf_keys = [
        "spark.executor.instances",
        "spark.executor.cores",
        "spark.executor.memory",
        "spark.executor.memoryOverhead",
        "spark.driver.memory",
        "spark.sql.shuffle.partitions",
        "spark.sql.files.maxPartitionBytes",
        "spark.default.parallelism",
    ]
    conf = {k: sc.getConf().get(k, None) for k in conf_keys}

    header = {
        "run_id": run_id,
        "input_path": args.inp,
        "output_path": args.out,
        "input_bytes": input_bytes,
        "input_human": human_bytes(input_bytes),
        "conf": conf,
    }
    print("=== RUN_HEADER ===")
    print(json.dumps(header, indent=2))
    print("==================")

    t0 = time.time()

    # ---- ETL: compute 1s bars (Spark SQL) ----
    df = spark.read.parquet(args.inp)

    # ts_us -> ts_s
    df = df.withColumn("ts_s", (F.col("ts_us").cast("long") / F.lit(1_000_000)).cast("long"))

    # mid price
    df = df.withColumn("mid", ((F.col("bid").cast("double") + F.col("ask").cast("double")) / F.lit(2.0)))

    # spread
    df = df.withColumn("spread", (F.col("ask").cast("double") - F.col("bid").cast("double")))

    # aggregate by symbol_id, ts_s
    agg = (
        df.groupBy("symbol_id", "ts_s")
          .agg(
              F.sum(F.col("size")).cast("long").alias("volume"),
              # vwap = sum(mid*size)/sum(size)
              (F.sum(F.col("mid") * F.col("size")) / F.sum(F.col("size"))).alias("vwap"),
              F.avg(F.col("spread")).alias("spread_mean"),
          )
    )

    # vwap_ret_1s per symbol_id
    w = Window.partitionBy("symbol_id").orderBy("ts_s")
    out = (
        agg.withColumn("prev_vwap", F.lag("vwap").over(w))
           .withColumn("vwap_ret_1s", F.when(F.col("prev_vwap").isNull(), F.lit(0.0))
                                     .otherwise((F.col("vwap") / F.col("prev_vwap")) - F.lit(1.0)))
           .drop("prev_vwap")
    )

    os.makedirs(args.out, exist_ok=True)
    out.write.mode("overwrite").parquet(args.out)

    elapsed = time.time() - t0

    # output sizing
    output_bytes = list_status_bytes(args.out)

    footer = {
        "run_id": run_id,
        "elapsed_seconds": elapsed,
        "output_bytes": int(output_bytes),
        "output_human": human_bytes(int(output_bytes)),
    }
    print("=== RUN_FOOTER ===")
    print(json.dumps(footer, indent=2))
    print("==================")

    spark.stop()

if __name__ == "__main__":
    main()

PY