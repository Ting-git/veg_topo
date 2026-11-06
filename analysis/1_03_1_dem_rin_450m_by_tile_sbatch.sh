#! /usr/bin/bash -l
#SBATCH --job-name="dem450m"
#SBATCH --time=48:00:00
#SBATCH --account=invest
#SBATCH --qos=job_icpu-stocker
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --partition=icpu-stocker
#SBATCH --cpus-per-task=100
#SBATCH --mem=300G  #
#SBATCH --mail-user=ting.tan@unibe.ch
#SBATCH --mail-type=BEGIN,END,FAIL
#SBATCH --chdir=/storage/homefs/tt26y485/veg_topo/analysis

# Set personal R library
export R_LIBS_USER=/storage/homefs/tt26y485/R/x86_64-pc-linux-gnu-library/4.5

# Load modules
module load foss/2025a
module load R-bundle-CRAN/2025.10-foss-2025a

# Job information
echo "=================================================="
echo "Job started on: $(date --rfc-3339=seconds)"
echo "Job ID: $SLURM_JOB_ID"
echo "Job name: $SLURM_JOB_NAME"
echo "Hostname: $(hostname)"
echo "Working directory: $PWD"
echo "R_LIBS_USER: $R_LIBS_USER"
echo "CPU cores allocated: $SLURM_CPUS_PER_TASK"
echo "Memory allocated: $SLURM_MEM_PER_NODE"
echo "=================================================="

echo ""
echo "=================================================="
echo "Step 1: Running main R script"
echo "=================================================="


Rscript -e 'cat("Running script: 1_03_1_dem_rin_450m_by_tile.R\n"); source("1_03_1_dem_rin_450m_by_tile.R")'

# Capture R script exit status
R_EXIT_STATUS=$?

echo ""
echo "=================================================="
echo "Job finished on: $(date --rfc-3339=seconds)"
echo "R script exit status: $R_EXIT_STATUS"
echo "Job ID: $SLURM_JOB_ID"
echo "Job name: $SLURM_JOB_NAME"
echo "Total elapsed time: ${SECONDS} seconds ($(printf '%02d:%02d:%02d' $((SECONDS/3600)) $((SECONDS%3600/60)) $((SECONDS%60))))"
echo "=================================================="

# Exit with the same status as the R script
exit $R_EXIT_STATUS
