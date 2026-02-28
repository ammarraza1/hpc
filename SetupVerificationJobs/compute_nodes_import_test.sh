13.Compute node import test
cat > /tmp/py_env_check.slurm <<'EOF'
#!/bin/bash
#SBATCH -J py-env-check
#SBATCH -p pcs-etl-queue
#SBATCH -N 1
#SBATCH --ntasks=1
#SBATCH -t 00:10:00
#SBATCH -o /mnt/fsx/hpc-pipeline/logs/%x.%j.out
#SBATCH -e /mnt/fsx/hpc-pipeline/logs/%x.%j.err

set -euo pipefail
source /mnt/fsx/hpc-pipeline/venv/bin/activate

echo "Compute host(s): $SLURM_JOB_NODELIST"
srun -N 1 -n 1 /bin/bash -lc 'python - << "PY"
import pyarrow, pyspark, pandas, numpy
print("All imports OK on compute node")
PY'
EOF

sbatch /tmp/py_env_check.slurm

cat /mnt/fsx/hpc-pipeline/logs/py-env-check.*.out
cat /mnt/fsx/hpc-pipeline/logs/py-env-check.*.err