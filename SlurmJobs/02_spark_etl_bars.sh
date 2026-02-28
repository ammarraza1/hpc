cat > /mnt/fsx/hpc-spark-etl/slurm/02_spark_etl_bars.slurm <<'EOF'
#!/bin/bash
#SBATCH -J spark-etl-bars
#SBATCH -p pcs-etl-queue
#SBATCH -N 3
#SBATCH --ntasks-per-node=1
#SBATCH --cpus-per-task=8
#SBATCH --time=02:00:00
#SBATCH -o /mnt/fsx/hpc-spark-etl/logs/%x.%j.out
#SBATCH -e /mnt/fsx/hpc-spark-etl/logs/%x.%j.err

set -euo pipefail

ts(){ date -u +"[%Y-%m-%dT%H:%M:%SZ]"; }
log(){ echo "$(ts) $*"; }

tcp_check() {
  local host="$1" port="$2"
  (echo >/dev/tcp/"$host"/"$port") >/dev/null 2>&1
}

# ---------------- defaults (override via sbatch args) ----------------
RAW_IN="/mnt/fsx/hpc-ray-etl/raw/ticks_run_1b"
OUT_DIR="/mnt/fsx/hpc-spark-etl/curated/spark_bars_run${SLURM_JOB_ID}"
SPARK_APP="/mnt/fsx/hpc-spark-etl/src/02_spark_etl_bars.py"

CORES_PER_EXECUTOR=8
EXEC_MEM_GB=24
EXEC_OH_GB=6
DRIVER_CORES=2
DRIVER_MEM_GB=12

# Ray matching: default is 1x worker CPUs (same as your Ray table)
RAY_PARALLELISM=""   # if empty, computed as number of worker_cpus
SHUFFLE_PARTITIONS=""

MAX_PART_MB=128
EXTRA_CONFS=()

while [[ $# -gt 0 ]]; do
  case "$1" in
    --in) RAW_IN="$2"; shift 2 ;;
    --out) OUT_DIR="$2"; shift 2 ;;
    --app) SPARK_APP="$2"; shift 2 ;;

    --cores-per-executor) CORES_PER_EXECUTOR="$2"; shift 2 ;;
    --executor-mem-gb)    EXEC_MEM_GB="$2"; shift 2 ;;
    --executor-oh-gb)     EXEC_OH_GB="$2"; shift 2 ;;
    --driver-cores)       DRIVER_CORES="$2"; shift 2 ;;
    --driver-mem-gb)      DRIVER_MEM_GB="$2"; shift 2 ;;

    --max-part-mb)        MAX_PART_MB="$2"; shift 2 ;;
    --ray-parallelism)    RAY_PARALLELISM="$2"; shift 2 ;;
    --shuffle-partitions) SHUFFLE_PARTITIONS="$2"; shift 2 ;;

    --conf) EXTRA_CONFS+=( "$2" ); shift 2 ;;

    *) log "ERROR: unknown arg: $1"; exit 2 ;;
  esac
done

RUN_DIR="/mnt/fsx/hpc-spark-etl/spark/${SLURM_JOB_ID}"
LOG_DIR="${RUN_DIR}/logs"
TMP_DIR="${RUN_DIR}/tmp"
EVENTLOG_DIR="/mnt/fsx/hpc-spark-etl/spark-eventlog"
mkdir -p "$LOG_DIR" "$TMP_DIR" "$EVENTLOG_DIR"

# venv (optional)
if [[ -f /mnt/fsx/hpc-pipeline/venv/bin/activate ]]; then
  source /mnt/fsx/hpc-pipeline/venv/bin/activate
fi

# Java/Spark env
[[ -f /etc/profile.d/java.sh ]] && source /etc/profile.d/java.sh
[[ -f /etc/profile.d/spark.sh ]] && source /etc/profile.d/spark.sh

: "${SPARK_HOME:=/mnt/fsx/spark/current}"
SPARK_SUBMIT="${SPARK_HOME}/bin/spark-submit"
SPARK_CLASS="${SPARK_HOME}/bin/spark-class"

if [[ ! -x "$SPARK_SUBMIT" || ! -x "$SPARK_CLASS" ]]; then
  log "ERROR: Spark binaries not found under SPARK_HOME=$SPARK_HOME"
  exit 1
fi

if [[ -z "${JAVA_HOME:-}" ]]; then
  [[ -d /usr/lib/jvm/java-17-amazon-corretto.x86_64 ]] && export JAVA_HOME=/usr/lib/jvm/java-17-amazon-corretto.x86_64
fi
[[ -n "${JAVA_HOME:-}" ]] || { log "ERROR: JAVA_HOME is empty"; exit 1; }

[[ -d "$RAW_IN" ]] || { log "ERROR: input dir not found: $RAW_IN"; exit 1; }
[[ -f "$SPARK_APP" ]] || { log "ERROR: spark app not found: $SPARK_APP"; exit 1; }

# ---------------- node selection ----------------
mapfile -t NODES < <(scontrol show hostnames "$SLURM_JOB_NODELIST")
[[ "${#NODES[@]}" -ge 3 ]] || { log "ERROR: need 3 nodes (-N 3) for 1 master + 2 workers"; exit 1; }

MASTER_NODE="${NODES[0]}"
WORKER_NODES=("${NODES[@]:1}")
NUM_WORKERS="${#WORKER_NODES[@]}"

MASTER_IP="$(srun -N1 -n1 -w "$MASTER_NODE" /bin/bash -lc "hostname -I | awk '{print \$1}'")"
MASTER_URL="spark://${MASTER_IP}:7077"

MAX_PART_BYTES=$((MAX_PART_MB * 1024 * 1024))

# ---------------- allocation logging (nodes/cpus) ----------------
ALLOC_NODES="${SLURM_JOB_NUM_NODES:-${#NODES[@]}}"

# CPUs per node: prefer SLURM_CPUS_ON_NODE (for this job allocation). Fallback to --cpus-per-task.
CPUS_PER_NODE="${SLURM_CPUS_ON_NODE:-1}" 
ALLOC_CPUS=$(( ALLOC_NODES * CPUS_PER_NODE ))

WORKER_CPUS=$(( NUM_WORKERS * CORES_PER_EXECUTOR ))

if [[ -z "${RAY_PARALLELISM}" ]]; then
  RAY_PARALLELISM=$(( WORKER_CPUS ))
fi

log "================== ALLOCATION =================="
log "ALLOC_NODES=${ALLOC_NODES}  CPUS_PER_NODE=${CPUS_PER_NODE}  ALLOC_CPUS=${ALLOC_CPUS}"
log "MASTER_NODE=${MASTER_NODE}"
log "WORKER_NODES=${NUM_WORKERS}  WORKER_CPUS=${WORKER_CPUS}  (CORES_PER_EXECUTOR=${CORES_PER_EXECUTOR})"
log "RAY_PARALLELISM_TARGET=${RAY_PARALLELISM}"
log "SLURM_JOB_ID=${SLURM_JOB_ID}  PARTITION=${SLURM_JOB_PARTITION:-unknown}"
log "SLURM_JOB_NODELIST=${SLURM_JOB_NODELIST}"
log "==============================================="

# Optional: add best-effort Slurm job CPU details
if command -v scontrol >/dev/null 2>&1; then
  JOB_CPU_LINE="$(scontrol show job "${SLURM_JOB_ID}" 2>/dev/null | tr ' ' '\n' | egrep -E 'NumNodes=|NumCPUs=|CPUs/Task=|TRES=' | paste -sd' ' -)"
  [[ -n "${JOB_CPU_LINE}" ]] && log "SLURM_JOB_CPU_DETAIL: ${JOB_CPU_LINE}"
fi

log "RAW_IN=$RAW_IN"
log "OUT_DIR=$OUT_DIR"
log "SPARK_APP=$SPARK_APP"
log "JAVA_HOME=$JAVA_HOME"
log "SPARK_HOME=$SPARK_HOME"
log "EXEC: cores=${CORES_PER_EXECUTOR} mem=${EXEC_MEM_GB}g oh=${EXEC_OH_GB}g"
log "DRIVER: cores=${DRIVER_CORES} mem=${DRIVER_MEM_GB}g"
log "FILES: maxPartitionBytes=${MAX_PART_BYTES} (MAX_PART_MB=${MAX_PART_MB})"

MASTER_PID=""
WORKERS_PID=""

cleanup() {
  log "[cleanup] stopping spark steps (best-effort)"
  [[ -n "$WORKERS_PID" ]] && kill "$WORKERS_PID" >/dev/null 2>&1 || true
  [[ -n "$MASTER_PID"  ]] && kill "$MASTER_PID"  >/dev/null 2>&1 || true
  sleep 2
  [[ -n "$WORKERS_PID" ]] && kill -9 "$WORKERS_PID" >/dev/null 2>&1 || true
  [[ -n "$MASTER_PID"  ]] && kill -9 "$MASTER_PID"  >/dev/null 2>&1 || true
}
trap cleanup EXIT

export SPARK_NICENESS=0

# ---------- Step 1: start master (dedicated node) ----------
log "[start] Spark Master on ${MASTER_NODE} (MASTER_URL=${MASTER_URL})"
srun -N1 -n1 -w "$MASTER_NODE" --cpus-per-task=${DRIVER_CORES} --mem=${DRIVER_MEM_GB}G \
  --output="${LOG_DIR}/master.out" --error="${LOG_DIR}/master.err" \
  /bin/bash -lc "
    set -euo pipefail
    export JAVA_HOME='${JAVA_HOME}'
    export SPARK_HOME='${SPARK_HOME}'
    export PATH=\"\${SPARK_HOME}/bin:\${PATH}\"
    exec \"\${SPARK_HOME}/bin/spark-class\" org.apache.spark.deploy.master.Master \
      --host '${MASTER_IP}' --port 7077 --webui-port 8080
  " &
MASTER_PID=$!
log "[start] master srun pid=${MASTER_PID}"

log "[verify] waiting for master RPC ${MASTER_IP}:7077"
for i in $(seq 1 90); do
  if tcp_check "$MASTER_IP" 7077; then
    log "MASTER_READY ${MASTER_IP}:7077"
    break
  fi
  sleep 2
  [[ "$i" -eq 90 ]] && { log "ERROR: master did not open port 7077"; exit 1; }
done

# ---------- Step 2: start workers (worker-only nodes) ----------
log "[start] Spark Workers on ${NUM_WORKERS} nodes: ${WORKER_NODES[*]}"
WORKER_MEM_GB=$(( EXEC_MEM_GB + EXEC_OH_GB ))

srun -N "${NUM_WORKERS}" -n "${NUM_WORKERS}" --ntasks-per-node=1 \
  -w "$(IFS=,; echo "${WORKER_NODES[*]}")" \
  --cpus-per-task=${CORES_PER_EXECUTOR} --mem=${WORKER_MEM_GB}G \
  --output="${LOG_DIR}/worker.%t.out" --error="${LOG_DIR}/worker.%t.err" \
  /bin/bash -lc "
    set -euo pipefail
    export JAVA_HOME='${JAVA_HOME}'
    export SPARK_HOME='${SPARK_HOME}'
    export PATH=\"\${SPARK_HOME}/bin:\${PATH}\"

    # Advertise real resources to Spark (Slurm step itself is 1 CPU/1G)
    export SPARK_WORKER_CORES='${CORES_PER_EXECUTOR}'
    export SPARK_WORKER_MEMORY='${WORKER_MEM_GB}g'
    export SPARK_LOCAL_DIRS='${TMP_DIR}'

    IP=\$(hostname -I | awk '{print \$1}')
    exec \"\${SPARK_HOME}/bin/spark-class\" org.apache.spark.deploy.worker.Worker \
      --host \"\$IP\" --webui-port 8081 '${MASTER_URL}'
  " &
WORKERS_PID=$!
log "[start] workers srun pid=${WORKERS_PID}"

# Best-effort: verify alive workers appear on master UI
log "[verify] waiting for workers to appear on master UI"
for i in $(seq 1 60); do
  if curl -sf "http://${MASTER_IP}:8080/json/" | grep -q '"alive":true'; then
    log "WORKERS_REGISTERED"
    break
  fi
  sleep 2
done

# ---------- Step 3: run spark-submit on master node ----------
EXTRA_CONF_FILE="${RUN_DIR}/extra_confs.txt"
: > "${EXTRA_CONF_FILE}"
for kv in "${EXTRA_CONFS[@]}"; do
  [[ -n "$kv" ]] && printf '%s\n' "$kv" >> "${EXTRA_CONF_FILE}"
done

DRIVER_SCRIPT="${RUN_DIR}/run_driver.sh"
cat > "${DRIVER_SCRIPT}" <<'EOS'
#!/usr/bin/env bash
set -euo pipefail

export PATH="${SPARK_HOME}/bin:${PATH}"
export SPARK_LOCAL_DIRS="${TMP_DIR}"

args=()
args+=(--master "${MASTER_URL}")
args+=(--deploy-mode client)
args+=(--name "spark-etl-bars-${SLURM_JOB_ID}")

# resources
args+=(--executor-cores "${CORES_PER_EXECUTOR}")
args+=(--executor-memory "${EXEC_MEM_GB}g")
args+=(--driver-cores "${DRIVER_CORES}")
args+=(--driver-memory "${DRIVER_MEM_GB}g")

# mandatory env + overhead
args+=(--conf "spark.executorEnv.JAVA_HOME=${JAVA_HOME}")
args+=(--conf "spark.executor.memoryOverhead=${EXEC_OH_GB}g")

# temp dirs
args+=(--conf "spark.driver.extraJavaOptions=-Djava.io.tmpdir=${TMP_DIR}")
args+=(--conf "spark.executor.extraJavaOptions=-Djava.io.tmpdir=${TMP_DIR}")
args+=(--conf "spark.local.dir=${TMP_DIR}")

# event log
args+=(--conf "spark.eventLog.enabled=true")
args+=(--conf "spark.eventLog.dir=file:${EVENTLOG_DIR}")

# partition sizing
args+=(--conf "spark.sql.files.maxPartitionBytes=${MAX_PART_BYTES}")

# ---- Ray matching ----
# Match Ray's reported "Parallelism" by forcing both default parallelism and shuffle partitions.
args+=(--conf "spark.default.parallelism=${RAY_PARALLELISM}")
args+=(--conf "spark.sql.shuffle.partitions=${SHUFFLE_PARTITIONS}")


# user extra confs (k=v per line)
if [[ -f "${EXTRA_CONF_FILE}" && -s "${EXTRA_CONF_FILE}" ]]; then
  while IFS= read -r kv; do
    [[ -n "${kv}" ]] && args+=(--conf "${kv}")
  done < "${EXTRA_CONF_FILE}"
fi

# Persist exact command
{
  printf '%q ' "${SPARK_SUBMIT}" "${args[@]}" "${SPARK_APP}" --in "${RAW_IN}" --out "${OUT_DIR}"
  echo
} > "$(dirname "${EXTRA_CONF_FILE}")/spark-submit.cmd"

exec "${SPARK_SUBMIT}" "${args[@]}" "${SPARK_APP}" --in "${RAW_IN}" --out "${OUT_DIR}" --shuffle_partitions "${SHUFFLE_PARTITIONS}"
EOS
chmod +x "${DRIVER_SCRIPT}"

log "[run] spark-submit pinned to ${MASTER_NODE} (RayParallelism=${RAY_PARALLELISM})"
srun -N1 -n1 -w "$MASTER_NODE" --cpus-per-task="${DRIVER_CORES}" --mem=${DRIVER_MEM_GB}G \
  --output="${LOG_DIR}/app_stdout.log" --error="${LOG_DIR}/app_stderr.log" \
  env \
    JAVA_HOME="${JAVA_HOME}" \
    SPARK_HOME="${SPARK_HOME}" \
    SPARK_SUBMIT="${SPARK_SUBMIT}" \
    MASTER_URL="${MASTER_URL}" \
    SPARK_APP="${SPARK_APP}" \
    RAW_IN="${RAW_IN}" \
    OUT_DIR="${OUT_DIR}" \
    TMP_DIR="${TMP_DIR}" \
    EVENTLOG_DIR="${EVENTLOG_DIR}" \
    MAX_PART_BYTES="${MAX_PART_BYTES}" \
    CORES_PER_EXECUTOR="${CORES_PER_EXECUTOR}" \
    EXEC_MEM_GB="${EXEC_MEM_GB}" \
    EXEC_OH_GB="${EXEC_OH_GB}" \
    DRIVER_CORES="${DRIVER_CORES}" \
    DRIVER_MEM_GB="${DRIVER_MEM_GB}" \
    RAY_PARALLELISM="${RAY_PARALLELISM}" \
    EXTRA_CONF_FILE="${EXTRA_CONF_FILE}" \
    SLURM_JOB_ID="${SLURM_JOB_ID}" \
    SHUFFLE_PARTITIONS="${SHUFFLE_PARTITIONS}" \
  /bin/bash "${DRIVER_SCRIPT}"

log "DONE. Output: ${OUT_DIR}"
EOF

sbatch -N 17 --exclusive /mnt/fsx/hpc-spark-etl/slurm/02_spark_etl_bars.slurm \
  --executor-mem-gb 24 \
  --executor-oh-gb 6 \
  --driver-cores 2 \
  --driver-mem-gb 12 \
  --ray-parallelism 128 \
  --shuffle-partitions 128
  