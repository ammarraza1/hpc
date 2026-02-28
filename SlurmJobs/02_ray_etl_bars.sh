cat > /mnt/fsx/hpc-ray-etl/slurm/02_ray_etl_bars.slurm <<'EOF'
#!/bin/bash
#SBATCH -J ray-etl
#SBATCH -p pcs-etl-queue
#SBATCH --ntasks-per-node=1
#SBATCH --cpus-per-task=8
#SBATCH -t 01:00:00
#SBATCH -o /mnt/fsx/hpc-ray-etl/logs/%x.%j.out
#SBATCH -e /mnt/fsx/hpc-ray-etl/logs/%x.%j.err

set -euo pipefail

# -------------------------
# Defaults (override via sbatch args after script path)
# -------------------------
RAW_IN="/mnt/fsx/hpc-ray-etl/raw/ticks_run_1b"
RUN_ID="${SLURM_JOB_ID}"
OUT_DIR="/mnt/fsx/hpc-ray-etl/curated/bars_run${RUN_ID}"
ETL_PY="/mnt/fsx/hpc-ray-etl/src/02_ray_etl_bars.py"

VENV_ACTIVATE="/mnt/fsx/hpc-pipeline/venv/bin/activate"
RAY_BIN="/mnt/fsx/hpc-pipeline/venv/bin/ray"
PY_BIN="/mnt/fsx/hpc-pipeline/venv/bin/python"

RAY_PORT="6379"
PARALLELISM=""   # If empty, we will compute a sensible default below.

BASE="/mnt/fsx/hpc-ray-etl"
RUN_DIR="${BASE}/ray/${RUN_ID}"
LOG_DIR="${RUN_DIR}/logs"
mkdir -p "${LOG_DIR}"

ts() { date -u +"%Y-%m-%dT%H:%M:%SZ"; }
log() { echo "[$(ts)] $*"; }

usage() {
  cat <<USAGE
Usage:
  sbatch -N <nodes> [--exclusive] $(basename "$0") [options]

Options (after script path):
  --in PATH             Input directory (default: ${RAW_IN})
  --out PATH            Output directory (default: ${OUT_DIR})
  --etl PATH            ETL python file (default: ${ETL_PY})
  --parallelism INT     Ray parallelism (default: computed = (N-1)*cpus_per_worker)
  --ray-port INT        Ray GCS port (default: ${RAY_PORT})

Notes:
  -N is specified at sbatch submission time (e.g., sbatch -N 4 ...).
  This job keeps PROCID=0 as head and PROCID>=1 as workers.
USAGE
}

# -------------------------
# Parse args (passed after script path)
# -------------------------
while [[ $# -gt 0 ]]; do
  case "$1" in
    --in) RAW_IN="$2"; shift 2 ;;
    --out) OUT_DIR="$2"; shift 2 ;;
    --etl) ETL_PY="$2"; shift 2 ;;
    --parallelism) PARALLELISM="$2"; shift 2 ;;
    --ray-port) RAY_PORT="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) log "ERROR: unknown arg: $1"; usage; exit 2 ;;
  esac
done

# -------------------------
# Sanity: need >=2 nodes if you want 1 head + >=1 worker
# -------------------------
if [[ "${SLURM_JOB_NUM_NODES:-0}" -lt 2 ]]; then
  log "ERROR: need at least -N 2 (1 head + >=1 worker). Got SLURM_JOB_NUM_NODES=${SLURM_JOB_NUM_NODES:-unset}"
  exit 1
fi

# Derive default parallelism if not set:
# total worker CPUs = (N-1) * cpus_per_task (since 1 task per worker node and cpus-per-task pinned)
WORKER_NODES_COUNT=$((SLURM_JOB_NUM_NODES - 1))
WORKER_CPUS_TOTAL=$((WORKER_NODES_COUNT * SLURM_CPUS_PER_TASK))
if [[ -z "${PARALLELISM}" ]]; then
  PARALLELISM="${WORKER_CPUS_TOTAL}"
fi

# -------------------------
# Slurm node discovery
# -------------------------
mapfile -t HOSTS < <(scontrol show hostnames "${SLURM_JOB_NODELIST}" | sed '/^\s*$/d' | grep -v '^\(null\)$' || true)
if [[ "${#HOSTS[@]}" -lt 1 ]]; then
  log "ERROR: could not resolve hosts from SLURM_JOB_NODELIST=${SLURM_JOB_NODELIST}"
  exit 1
fi

HEAD_NODE="${HOSTS[0]}"
WORKER_NODES=("${HOSTS[@]:1}")

# Compute head IP on the head node
HEAD_IP="$(srun -N1 -n1 -w "${HEAD_NODE}" /bin/bash -lc "hostname -i | awk '{print \$1}'")"
HEAD_ADDR="${HEAD_IP}:${RAY_PORT}"

# -------------------------
# Allocation logging (nodes/cpus)
# -------------------------
log "=== ALLOCATION ==="
log "JOBID=${SLURM_JOB_ID} PARTITION=${SLURM_JOB_PARTITION:-unknown}"
log "SLURM_JOB_NODELIST=${SLURM_JOB_NODELIST}"
log "SLURM_JOB_NUM_NODES=${SLURM_JOB_NUM_NODES}  SLURM_NTASKS=${SLURM_NTASKS:-unset}"
log "NTASKS_PER_NODE=${SLURM_NTASKS_PER_NODE:-1}  CPUS_PER_TASK=${SLURM_CPUS_PER_TASK}"
log "HEAD_NODE=${HEAD_NODE} HEAD_IP=${HEAD_IP} HEAD_ADDR=${HEAD_ADDR}"
log "WORKER_NODES_COUNT=${WORKER_NODES_COUNT} WORKER_CPUS_TOTAL=${WORKER_CPUS_TOTAL}"
log "PARALLELISM=${PARALLELISM}"
log "WORKER_NODES: ${WORKER_NODES[*]}"

# Optional: show per-node CPU count (best-effort)
log "=== NODE CPU SNAPSHOT (best-effort) ==="
srun -N "${SLURM_JOB_NUM_NODES}" -n "${SLURM_JOB_NUM_NODES}" --ntasks-per-node=1 /bin/bash -lc \
  "echo \"NODE=\$(hostname -s) nproc=\$(nproc)\" " \
  | sort -k1,1 || true

# -------------------------
# Preflight (on head node)
# -------------------------
log "Preflight: verify venv + inputs (on head node)"
srun -N1 -n1 -w "${HEAD_NODE}" /bin/bash -lc "
  set -euxo pipefail
  echo PRE_1_\$(date -u +%FT%TZ)
  source '${VENV_ACTIVATE}'
  echo PRE_2_\$(date -u +%FT%TZ)
  ${PY_BIN} -c 'import ray, pandas, pyarrow; print(\"IMPORTS_OK\")'
  echo PRE_3_\$(date -u +%FT%TZ)
  ls -ld '${RAW_IN}'
  ls -l  '${ETL_PY}'
  echo PRE_4_\$(date -u +%FT%TZ)
"
log "Preflight: done"

# -------------------------
# Cleanup helper (best-effort)
# -------------------------
cleanup_all() {
  log "CLEANUP: stop Ray on all nodes (best-effort; do not fail job)"
  srun -N "${SLURM_JOB_NUM_NODES}" -n "${SLURM_JOB_NUM_NODES}" --ntasks-per-node=1 /bin/bash -lc "
    set +e
    source '${VENV_ACTIVATE}' >/dev/null 2>&1 || true
    '${RAY_BIN}' stop -f >/dev/null 2>&1 || true
    exit 0
  " || true
}
trap cleanup_all EXIT

# -------------------------
# Launch Ray cluster + Run ETL (single srun step)
# -------------------------
log "Launching single-step Ray cluster + ETL (dashboard disabled, node-local tempdir)"
srun -N "${SLURM_JOB_NUM_NODES}" -n "${SLURM_JOB_NUM_NODES}" --ntasks-per-node=1 /bin/bash -lc "
  set -euo pipefail
  source '${VENV_ACTIVATE}'
  export RAY_ADDRESS='${HEAD_ADDR}'

  PROCID=\"\${SLURM_PROCID}\"
  HOST=\$(hostname -f)
  NODE_IP=\$(hostname -i | awk '{print \$1}')
  RAY_TMP='/tmp/ray_${RUN_ID}'
  mkdir -p \"\${RAY_TMP}\"

  echo \"PROCID=\${PROCID} HOST=\${HOST} NODE_IP=\${NODE_IP}\"
  echo \"HEAD_ADDR=${HEAD_ADDR}\"

  tcp_wait () {
    python - <<PY
import socket, time
host='${HEAD_IP}'; port=int('${RAY_PORT}')
deadline=time.time()+60
last=None
while time.time()<deadline:
    s=socket.socket(); s.settimeout(2)
    try:
        s.connect((host,port)); s.close()
        print('TCP_READY', host, port)
        raise SystemExit(0)
    except Exception as e:
        last=e
        time.sleep(1)
print('TCP_FAIL', host, port, last)
raise SystemExit(2)
PY
  }

  if [[ \"\${PROCID}\" -eq 0 ]]; then
    echo \"Starting Ray head on ${HEAD_ADDR} (temp-dir local: \${RAY_TMP})\"

    export RAY_DISABLE_DASHBOARD=1

    '${RAY_BIN}' start --head \
      --node-ip-address=\"\${NODE_IP}\" \
      --port='${RAY_PORT}' \
      --disable-usage-stats \
      --include-dashboard=false \
      --temp-dir=\"\${RAY_TMP}\" \
      >'${LOG_DIR}/ray_head_start.log' 2>&1

    tcp_wait
    echo \"HEAD_TCP_READY ${HEAD_IP} ${RAY_PORT}\"

    python - <<'PY'
import time, ray
ray.init(address='${HEAD_ADDR}')
deadline=time.time()+180
target=int('${SLURM_JOB_NUM_NODES}')
while time.time()<deadline:
    n=len([x for x in ray.nodes() if x.get('Alive')])
    print(f'RAY_ALIVE_NODES {n}/{target}', flush=True)
    if n>=target:
        break
    time.sleep(2)
ray.shutdown()
PY

    ('${RAY_BIN}' status --address='${HEAD_ADDR}' >'${LOG_DIR}/ray_status.log' 2>&1 && echo 'RAY_STATUS_OK') || echo 'RAY_STATUS_FAIL'

    echo \"Running ETL -> ${OUT_DIR}\"
    mkdir -p '${OUT_DIR}'
    '${PY_BIN}' '${ETL_PY}' \
      --in '${RAW_IN}' \
      --out '${OUT_DIR}' \
      --ray_address '${HEAD_ADDR}' \
      --parallelism '${PARALLELISM}' \
      >'${LOG_DIR}/etl_stdout.log' 2>'${LOG_DIR}/etl_stderr.log'

    echo 'ETL_DONE'
    '${RAY_BIN}' stop -f >/dev/null 2>&1 || true
    exit 0
  else
    tcp_wait
    echo \"WORKER_TCP_READY ${HEAD_IP} ${RAY_PORT}\"
    echo 'Starting Ray worker; blocking'
    '${RAY_BIN}' start --address='${HEAD_ADDR}' \
      --node-ip-address=\"\${NODE_IP}\" \
      --disable-usage-stats \
      --temp-dir=\"\${RAY_TMP}\" \
      --block \
      >'${LOG_DIR}/ray_worker_\${PROCID}.log' 2>&1
  fi
"

log "DONE. Output: ${OUT_DIR}"
EOF

sbatch -N 17 --exclusive /mnt/fsx/hpc-ray-etl/slurm/02_ray_etl_bars.slurm --parallelism 256