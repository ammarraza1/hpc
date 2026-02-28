#!/bin/bash
set -euxo pipefail

echo "HOSTNAME=$(hostname -f)"
echo "ROLE_HINT=${PCS_NODE_ROLE:-unknown}"

FSX_DNS="${1:-}"
FSX_MOUNT="${2:-}"
SPARK_VER="${3:-4.0.1}"

LOG=/var/log/pcs-fsx-spark-bootstrap.log
exec > >(tee -a "$LOG") 2>&1

echo "=== pcs-node-bootstrap START $(date -u) ==="
echo "FSX_DNS=$FSX_DNS"
echo "FSX_MOUNT=$FSX_MOUNT"
echo "SPARK_VER=$SPARK_VER"

if [[ -z "$FSX_DNS" || -z "$FSX_MOUNT" ]]; then
  echo "ERROR: FSX_DNS and FSX_MOUNT are required." >&2
  exit 1
fi

yum install -y ca-certificates curl tar gzip || true
update-ca-trust || true

yum install -y lustre-client || true

mkdir -p /mnt/fsx

echo "Waiting for FSx DNS..."
for i in $(seq 1 60); do
  if getent hosts "$FSX_DNS" >/dev/null 2>&1; then
    break
  fi
  sleep 10
done
getent hosts "$FSX_DNS" || { echo "ERROR: FSx DNS not resolvable: $FSX_DNS" >&2; exit 1; }

if mountpoint -q /mnt/fsx; then
  echo "/mnt/fsx already mounted"
else
  echo "Mounting FSx..."
  for i in $(seq 1 60); do
    if mount -t lustre -o noatime,flock "$FSX_DNS@tcp:/$FSX_MOUNT" /mnt/fsx; then
      break
    fi
    sleep 10
  done
fi

mountpoint -q /mnt/fsx || { echo "ERROR: FSx mount failed." >&2; mount | tail -n 80 >&2; exit 1; }

FSTAB_LINE="$FSX_DNS@tcp:/$FSX_MOUNT /mnt/fsx lustre defaults,noatime,flock,_netdev 0 0"
grep -qF "$FSX_DNS@tcp:/$FSX_MOUNT /mnt/fsx lustre" /etc/fstab || echo "$FSTAB_LINE" >> /etc/fstab

GROUP_NAME="ssm-user"
if ! getent group "$GROUP_NAME" >/dev/null 2>&1; then
  GROUP_NAME="root"
fi

mkdir -p /mnt/fsx/slurm/output
chown -R root:"$GROUP_NAME" /mnt/fsx/slurm/output
chmod -R 2775 /mnt/fsx/slurm/output

mkdir -p /mnt/fsx/spark
chown -R root:"$GROUP_NAME" /mnt/fsx/spark
chmod -R 2775 /mnt/fsx/spark

mkdir -p /mnt/fsx/hpc-pipeline/{raw,curated,logs,benchmarks,smoke}
chown -R root:"$GROUP_NAME" /mnt/fsx/hpc-pipeline
chmod -R 2775 /mnt/fsx/hpc-pipeline

mkdir -p /mnt/fsx/hpc-ray-etl/{src,conf,slurm,raw,curated,quality,benchmarks,logs,tmp}
chown -R root:"$GROUP_NAME" /mnt/fsx/hpc-ray-etl
chmod -R 2775 /mnt/fsx/hpc-ray-etl

mkdir -p /mnt/fsx/hpc-spark-etl/{src,conf,slurm,raw,curated,quality,benchmarks,logs,tmp}
chown -R root:"$GROUP_NAME" /mnt/fsx/hpc-spark-etl
chmod -R 2775 /mnt/fsx/hpc-spark-etl

# ---- Slurm auth/daemon sanity (critical for srun to work on compute nodes)
# Ensure munge is running before slurmd attempts auth.
if systemctl list-unit-files | grep -q '^munge\.service'; then
  systemctl enable munge || true
  systemctl restart munge || systemctl start munge || true
fi

# slurmd must be running on compute nodes for job steps to launch
if systemctl list-unit-files | grep -q '^slurmd\.service'; then
  systemctl restart slurmd || systemctl start slurmd || true
fi

# Give slurmd a moment to register/settle
sleep 10

cat >/etc/profile.d/slurm-mpi-default.sh <<'EOF'
# Default srun to non-MPI (workloads like Spark/ETL).
# Users can override per command: srun --mpi=pmix_v5 ...
export SLURM_MPI_TYPE=none
EOF
chmod 0644 /etc/profile.d/slurm-mpi-default.sh

yum install -y java-17-amazon-corretto-headless java-17-amazon-corretto || true
yum install -y java-17-amazon-corretto-devel || true

JAVA_HOME_GUESS=""
if [ -d /usr/lib/jvm/java-17-amazon-corretto.x86_64 ]; then
  JAVA_HOME_GUESS="/usr/lib/jvm/java-17-amazon-corretto.x86_64"
else
  JAVA_BIN="$(command -v java || true)"
  if [ -n "$JAVA_BIN" ]; then
    JAVA_HOME_GUESS="$(dirname "$(dirname "$(readlink -f "$JAVA_BIN")")")"
  fi
fi

if [ -n "$JAVA_HOME_GUESS" ]; then
  cat >/etc/profile.d/java.sh <<EOF
export JAVA_HOME="$JAVA_HOME_GUESS"
export PATH="\$JAVA_HOME/bin:\$PATH"
EOF
else
  # Do not set JAVA_HOME at all if we couldn't determine it.
  cat >/etc/profile.d/java.sh <<'EOF'
# JAVA_HOME not set by bootstrap (could not determine it).
# If needed, determine it dynamically:
#   JAVA_BIN="$(command -v java)"; JAVA_HOME="$(dirname "$(dirname "$(readlink -f "$JAVA_BIN")")")"
EOF
fi
chmod 0644 /etc/profile.d/java.sh


if [ -n "$JAVA_HOME_GUESS" ] && [ ! -x /usr/lib/jvm/java-17-amazon-corretto.x86_64/bin/java ]; then
  mkdir -p /usr/lib/jvm
  ln -sfn "$JAVA_HOME_GUESS" /usr/lib/jvm/java-17-amazon-corretto.x86_64
fi

SPARK_TGZ="spark-${SPARK_VER}-bin-hadoop3.tgz"
SPARK_BASE="/mnt/fsx/spark"
SPARK_DIR="$SPARK_BASE/spark-${SPARK_VER}-bin-hadoop3"
SPARK_URL="https://archive.apache.org/dist/spark/spark-${SPARK_VER}/${SPARK_TGZ}"

READY_MARK="$SPARK_BASE/.spark_${SPARK_VER}_READY"
LOCKDIR="$SPARK_BASE/.spark_install_lock_${SPARK_VER}"
LOCK_TS_FILE="$LOCKDIR/ts"

wait_ready() {
  for i in $(seq 1 180); do
    [ -f "$READY_MARK" ] && return 0
    sleep 5
  done
  return 1
}

if [ -f "$READY_MARK" ] && [ -d "$SPARK_DIR" ]; then
  echo "Spark already READY"
else
  if mkdir "$LOCKDIR" 2>/dev/null; then
    date +%s > "$LOCK_TS_FILE" || true
    cleanup_lock() { rm -rf "$LOCKDIR" || true; }
    trap cleanup_lock EXIT

    if [ ! -f "$READY_MARK" ]; then
      TMP_TGZ="$SPARK_BASE/${SPARK_TGZ}.tmp.$$"
      TMP_EXTRACT="$SPARK_BASE/.extract_spark_${SPARK_VER}_$$"

      rm -rf "$TMP_EXTRACT" || true
      mkdir -p "$TMP_EXTRACT"

      echo "Downloading Spark $SPARK_VER..."
      curl -fL --retry 10 --retry-delay 3 -o "$TMP_TGZ" "$SPARK_URL"

      echo "Extracting Spark $SPARK_VER..."
      tar -xzf "$TMP_TGZ" -C "$TMP_EXTRACT"
      rm -f "$TMP_TGZ"

      if [ ! -d "$TMP_EXTRACT/spark-${SPARK_VER}-bin-hadoop3" ]; then
        echo "ERROR: Spark extraction did not produce expected directory."
        exit 1
      fi

      if [ -d "$SPARK_DIR" ] && [ ! -f "$READY_MARK" ]; then
        mv "$SPARK_DIR" "$SPARK_DIR.old.$(date +%s)" || true
      fi

      mv "$TMP_EXTRACT/spark-${SPARK_VER}-bin-hadoop3" "$SPARK_DIR"
      rm -rf "$TMP_EXTRACT" || true

      chown -R root:"$GROUP_NAME" "$SPARK_DIR" || true
      chmod -R g+rwX "$SPARK_DIR" || true

      ln -sfn "$SPARK_DIR" "$SPARK_BASE/current"

      mkdir -p "$SPARK_BASE/current/conf"
      cat >"$SPARK_BASE/current/conf/spark-env.sh" <<'EOS'
#!/usr/bin/env bash
if [ -f /etc/profile.d/java.sh ]; then
  . /etc/profile.d/java.sh
fi
if [ -z "$JAVA_HOME" ] && command -v java >/dev/null 2>&1; then
  JAVA_BIN="$(command -v java)"
  JAVA_HOME="$(dirname "$(dirname "$(readlink -f "$JAVA_BIN")")")"
  export JAVA_HOME
fi
if [ -n "$JAVA_HOME" ]; then
  export PATH="$JAVA_HOME/bin:$PATH"
fi
EOS
      chmod 0755 "$SPARK_BASE/current/conf/spark-env.sh"

      date -u > "$READY_MARK"
      chmod 0644 "$READY_MARK"
      echo "Spark $SPARK_VER installed and READY."
    fi

    trap - EXIT
    cleanup_lock
  else
    if [ -f "$LOCK_TS_FILE" ]; then
      NOW="$(date +%s)"
      TS="$(cat "$LOCK_TS_FILE" 2>/dev/null || echo 0)"
      AGE=$((NOW - TS))
      if [ "$AGE" -gt 1800 ]; then
        echo "Stale Spark install lock detected (age=$AGE s). Removing lock."
        rm -rf "$LOCKDIR" || true
      fi
    fi

    echo "Waiting for Spark $SPARK_VER READY marker..."
    wait_ready || { echo "ERROR: Timed out waiting for Spark READY marker: $READY_MARK"; exit 1; }
  fi
fi

ln -sfn "$SPARK_DIR" "$SPARK_BASE/current"

cat >/etc/profile.d/spark.sh <<'EOS'
export SPARK_HOME=/mnt/fsx/spark/current
export PATH=$SPARK_HOME/bin:$PATH
EOS
chmod 0644 /etc/profile.d/spark.sh

chmod -R g+rwX /mnt/fsx/spark || true

echo "=== pcs-node-bootstrap END $(date -u) ==="
