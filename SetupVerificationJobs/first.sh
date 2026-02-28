1. Confirm compute nodes are using the intended subnet
cat > /tmp/fsx_nodecheck_robust.slurm <<'EOF'
#!/bin/bash
#SBATCH -J fsx-nodecheck
#SBATCH -p pcs-etl-queue
#SBATCH -N 2
#SBATCH --ntasks-per-node=1
#SBATCH -t 00:15:00
#SBATCH -o /mnt/fsx/hpc-pipeline/logs/%x.%j.out
#SBATCH -e /mnt/fsx/hpc-pipeline/logs/%x.%j.err

echo "Nodes: $SLURM_JOB_NODELIST"
echo "Testing srun + FSx visibility..."

srun -N $SLURM_JOB_NUM_NODES -n $SLURM_JOB_NUM_NODES /bin/bash -c '
  echo "----"
  echo "host=$(hostname -f)"
  echo -n "munge="; systemctl is-active munge || true
  echo "df -h /mnt/fsx:"
  /bin/df -h /mnt/fsx || echo "df failed"
  echo "mkdir smoke:"
  /bin/mkdir -p /mnt/fsx/hpc-pipeline/smoke || echo "mkdir failed"
  echo "write smoke file:"
  echo "hello from $(hostname -f) at $(date -u)" > /mnt/fsx/hpc-pipeline/smoke/hello.$(hostname -s).txt || echo "write failed"
  echo "list smoke dir:"
  /bin/ls -la /mnt/fsx/hpc-pipeline/smoke | head -n 20 || echo "ls failed"
'
echo "Done."
EOF

sbatch /tmp/fsx_nodecheck_robust.slurm

11.1 Verify output
cat /mnt/fsx/hpc-pipeline/logs/fsx-nodecheck.1.out
cat /mnt/fsx/hpc-pipeline/logs/fsx-nodecheck.1.err