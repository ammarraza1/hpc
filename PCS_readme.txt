1. After image creation:
CLUSTER_ID=$(aws pcs list-clusters --region us-east-1 --query 'clusters[0].id' --output text)
SECRET_ARN="$(aws pcs get-cluster --region us-east-1 --cluster-identifier "$CLUSTER_ID" --query 'cluster.slurmConfiguration.authKey.secretArn' --output text)"
set +H
aws secretsmanager get-secret-value  --region us-east-1  --secret-id "$SECRET_ARN"  --version-stage AWSCURRENT  --query 'SecretString'
cd ~
sudo -E ./pcs-multi-cluster-login-configure.sh --cluster-identifier "$CLUSTER_ID"

source ./activate-pcs-pcs-etl-cluster

2. Sanity checks
2.1 enter bash
echo "$SLURM_CONF"
ls -l "$SLURM_CONF"
sinfo
squeue
which sbatch
sbatch --version
cat /opt/aws/pcs/version
/opt/aws/pcs/scheduler/slurm-*/bin/sbatch --version
systemctl status "sackd-pcs-${PCS_CLUSTER_NAME}" --no-pager
systemctl status munge --no-pager
which mpicc
which mpirun
mpirun --version

3. Verify FSx is mounted
hostname
df -h | egrep -i "fsx|lustre|Filesystem"
mount | egrep -i "lustre|fsx"
ls -la /mnt/fsx
3.1 FSx write test
sudo mkdir -p /mnt/fsx/hpc-pipeline/smoke
echo "fsx_smoke $(date -u)" | sudo tee /mnt/fsx/hpc-pipeline/smoke/hello.txt
cat /mnt/fsx/hpc-pipeline/smoke/hello.txt

4. Shared Python venv on FSx (login node)
python3 -m venv /mnt/fsx/hpc-pipeline/venv
source /mnt/fsx/hpc-pipeline/venv/bin/activate
pip install --upgrade pip
pip install pyspark "pandas==1.5.3" "pyarrow==12.0.1" "numpy==1.26.4" ray[default] "ray[data]==2.9.3" "pip<25" "setuptools==65.5.1" "wheel" "packaging<25" grpcio grpcio-tools tqdm

pip freeze > requirements.txt

4.1 Validate
python -c "import pyarrow, pyspark, pandas, numpy, ray, ray.data as rd; print(f'venv OK on login and ray version: {ray.__version__}')"

5. Usefull commands:
cat /mnt/fsx/hpc-ray-etl/logs/ray-gen-raw.13.out
cat /mnt/fsx/hpc-ray-etl/logs/ray-gen-raw.13.err


cat /mnt/fsx/hpc-spark-etl/logs/spark-etl-bars.15.err
cat /mnt/fsx/hpc-spark-etl/logs/spark-etl-bars.19.out
cat /mnt/fsx/hpc-spark-etl/spark/14/logs/start_master.err
cat /mnt/fsx/hpc-spark-etl/spark/6/logs/master.err
cat /mnt/fsx/hpc-spark-etl/spark/6/logs/master.out
cat /mnt/fsx/hpc-rsparkay-etl/spark/6/logs/worker.err
cat /mnt/fsx/hpc-spark-etl/spark/6/logs/worker.out
cat /mnt/fsx/hpc-spark-etl/spark/15/logs/app_stderr.log
cat /mnt/fsx/hpc-spark-etl/spark/18/logs/app_stdout.log
# the decisive detail (why it exited)
tail -n 120 /mnt/fsx/hpc-ray-etl/spark/<JOBID>/logs/bash_xtrace.log



cat /mnt/fsx/hpc-ray-etl/logs/ray-etl.20.out
cat /mnt/fsx/hpc-ray-etl/logs/ray-etl.20.err
tail -n 200 /mnt/fsx/hpc-ray-etl/ray/20/logs/ray_head_start.log
tail -n 200 /mnt/fsx/hpc-ray-etl/ray/20/logs/etl_stderr.log

# how many CPUs does Slurm see in the node
scontrol show node pcs-etl-cng-c7i4x-1 | egrep -i "NodeName|CPUTot|CfgTRES|ThreadsPerCore|CoresPerSocket|Sockets|RealMemory|AllocTRES|CfgTRES|State="
sinfo -p pcs-etl-queue -N -o "%N STATE=%t CPUs=%c %m %e %C"

# how many physical CPUs in the node
srun -N1 -p pcs-etl-queue -w pcs-etl-cng-c7i4x-1 -n1 bash -lc "nproc && lscpu | egrep 'CPU\\(s\\)|Thread|Core|Socket'"

HEAD_NODE=$(scontrol show hostnames "$SLURM_JOB_NODELIST" | head -n 1) # Ray head will always be first of the hosts
HEAD_IP=$(srun -p pcs-etl-queue -N1 -n1 -w "$HEAD_NODE" /bin/bash -lc "hostname -i | awk '{print \$1}'")
NODELIST=$(scontrol show job 13 | awk -F= '/NodeList=/{print $2}' | awk '{print $1}')

# Live job status
scontrol show job 16 | egrep -i "NodeList|NumNodes|NumTasks|CPUs/Task"
squeue -j 1 -o "%.18i %.9P %.8T %.10M %.6D %R"

# how many nodes are being utilized: 
srun -p pcs-etl-queue -N1 -n1 -w "$HEAD_NODE" /mnt/fsx/hpc-pipeline/venv/bin/ray status --address="$HEAD_IP":6379

# detail of utilized nodes:
srun -p pcs-etl-queue -N1 -n1 -w "$HEAD_NODE" /mnt/fsx/hpc-pipeline/venv/bin/python - <<'PY'
import ray
ray.init(address="auto")
print("Nodes:")
for n in ray.nodes():
    print(n["NodeManagerAddress"], n["Resources"])
PY

srun -p pcs-etl-queue -N1 -n1 -w "$HEAD_NODE" /mnt/fsx/hpc-pipeline/venv/bin/python - <<'PY'
import ray
from collections import Counter

ray.init(address="auto")
tasks = ray.state.tasks()
nodes = Counter()

for t in tasks:
    if "node_id" in t:
        nodes[t["node_id"]] += 1

print("Tasks per node_id:")
for k,v in nodes.items():
    print(k, v)
PY

# utilization metrics: 
srun -p pcs-etl-queue -N4 -n4 --ntasks-per-node=1 /bin/bash -lc "hostname; mpstat 1 5 | tail -n +4"
srun -p pcs-etl-queue -N1 -n1 -w "$HEAD_NODE" /mnt/fsx/hpc-pipeline/venv/bin/ray memory --address=10.20.133.191:6379
srun -p pcs-etl-queue -N1 -n1 -w "${HEAD_NODE}" /mnt/fsx/hpc-pipeline/venv/bin/python - <<'PY'
import ray
ray.init(address="${HEAD_ADDR}")
alive=[n for n in ray.nodes() if n.get("Alive")]
print("alive_nodes:", len(alive))
for n in alive:
    print(n["NodeManagerAddress"], n["Resources"])
ray.shutdown()
PY

# check if output files are being written: 
ls -lh /mnt/fsx/hpc-ray-etl/curated/bars_run2 | head

# Resource utilization per active node:
srun -p pcs-etl-queue -N1 -n1 -w "$HEAD_NODE" /mnt/fsx/hpc-pipeline/venv/bin/python - <<'PY'
import ray
ray.init(address="auto")
print("Alive nodes:", sum(1 for n in ray.nodes() if n["Alive"]))
for n in ray.nodes():
    if not n["Alive"]:
        continue
    ip = n["NodeManagerAddress"]
    r = n["Resources"]
    print(f"{ip:15s} CPU={r.get('CPU',0)}  mem={r.get('memory',0)/1e9:.1f}GB  obj={r.get('object_store_memory',0)/1e9:.1f}GB")
ray.shutdown()
PY

srun -p pcs-etl-queue -N4 -n4 --ntasks-per-node=1 /bin/bash -lc '
  echo "=== $(hostname -f) ==="
  uptime
  ps -eo pcpu,pmem,comm,args --sort=-pcpu | head -n 15
'

srun -p pcs-etl-queue -N4 -n4 --ntasks-per-node=1 /bin/bash -lc '
  echo "=== $(hostname -f) ==="
  pgrep -af "raylet|gcs_server|ray::" | head -n 20 || echo "NO_RAY_PROCS"
'

# From the login node while job is running to check exactly how many CPUs Ray will schedule against.
srun --jobid $JOBID -N1 -n1 -w $HEAD_NODE /bin/bash -lc "
  source /mnt/fsx/hpc-pipeline/venv/bin/activate
  ray status --address=${HEAD_ADDR}
  python - <<'PY'
import ray
ray.init(address='${HEAD_ADDR}')
for n in ray.nodes():
    if n.get('Alive'):
        print(n['NodeName'], n['Resources'])
ray.shutdown()
PY
"


# confirm java and spark works in a fresh login shell
bash -lc "echo JAVA_HOME=\$JAVA_HOME; command -v java; java -version"
ls -l /mnt/fsx/spark/current/bin/spark-submit
/mnt/fsx/spark/current/bin/spark-submit --version

# verify spark can right to FSx
srun -p pcs-etl-queue -N1 -n1 /bin/bash -lc '
set -euo pipefail

[ -f /etc/profile.d/java.sh ] && source /etc/profile.d/java.sh || true
[ -f /etc/profile.d/spark.sh ] && source /etc/profile.d/spark.sh || true

echo "HOST=$(hostname -f)"
echo "JAVA_HOME=$JAVA_HOME"
command -v java
java -version

SPARK=/mnt/fsx/spark/current
OUT=/mnt/fsx/hpc-pipeline/smoke/slurm_spark_fsx_smoke_$(date -u +%Y%m%dT%H%M%SZ)

"$SPARK/bin/spark-submit" \
  --master local[2] \
  --conf spark.ui.enabled=false \
  --conf spark.eventLog.enabled=false \
  --conf spark.sql.warehouse.dir=/tmp/spark-warehouse \
  - <<EOF
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("slurm-fsx-smoke").getOrCreate()
df = spark.range(0, 100000).withColumnRenamed("id", "x")
df.write.mode("overwrite").parquet("$OUT")
print("WROTE_OK", "$OUT")
spark.stop()
EOF

test -d "$OUT" && echo "FSX_WRITE_OK: $OUT"
ls -la "$OUT" | head -n 20
'

# verify spark runs via slurm
srun -p pcs-etl-queue -N1 -n1 /bin/bash -lc '/mnt/fsx/spark/current/bin/spark-submit --master local[2] --conf spark.ui.enabled=false --conf spark.eventLog.enabled=false --class org.apache.spark.examples.SparkPi /mnt/fsx/spark/current/examples/jars/spark-examples_2.13-4.0.1.jar 3'

# trivial job to force a compute node to boot
cat > /tmp/force_boot.slurm <<'EOF'
#!/bin/bash
#SBATCH -p pcs-etl-queue
#SBATCH -N 1
#SBATCH --ntasks-per-node=1
#SBATCH --cpus-per-task=1
#SBATCH -t 00:05:00
hostname
sleep 300
EOF

sbatch /tmp/force_boot.slurm



