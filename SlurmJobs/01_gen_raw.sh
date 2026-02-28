cat > /mnt/fsx/hpc-ray-etl/slurm/01_gen_raw.slurm <<'EOF'
#!/bin/bash
#SBATCH -J ray-gen-raw
#SBATCH -p pcs-etl-queue
#SBATCH -N 1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=8
#SBATCH -t 00:30:00
#SBATCH -o /mnt/fsx/hpc-ray-etl/logs/%x.%j.out
#SBATCH -e /mnt/fsx/hpc-ray-etl/logs/%x.%j.err

set -euo pipefail
source /mnt/fsx/hpc-pipeline/venv/bin/activate

OUT=/mnt/fsx/hpc-ray-etl/raw/ticks_run_1b
mkdir -p "$OUT"

python /mnt/fsx/hpc-ray-etl/src/01_generate_ticks.py \
  --out "$OUT" \
  --rows 1_000_000_000 \
  --rows_per_file 10_000_000 \
  --compression zstd \
  --row_group_size 250000 \
  --symbols 2000

echo "Generation complete: ${OUT}"
EOF

sbatch /mnt/fsx/hpc-ray-etl/slurm/01_gen_raw.slurm