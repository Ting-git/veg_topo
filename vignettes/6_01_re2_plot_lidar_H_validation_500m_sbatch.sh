#! /usr/bin/bash -l
#SBATCH --job-name="lidarDataCheck"
#SBATCH --account=invest
#SBATCH --qos=job_icpu-stocker
#SBATCH --nodes=1
#SBATCH --time=4:00:00     #
#SBATCH --ntasks=1
#SBATCH --partition=icpu-stocker
#SBATCH --cpus-per-task=1
#SBATCH --mem=300G  # > 300 G
#SBATCH --mail-user=ting.tan@unibe.ch
#SBATCH --mail-type=BEGIN,END,FAIL
#SBATCH --chdir=/storage/homefs/tt26y485/veg_topo/vignettes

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

Rscript -e 'cat("Running script: ~/veg_topo/vignettes/6_01_re2_plot_lidar_H_validation_500m.Rmd\n");
rmarkdown::render("~/veg_topo/vignettes/6_01_re2_plot_lidar_H_validation_500m.Rmd")'

# Capture the exit status
EXIT_STATUS=$?
echo "=================================================="
echo "Job finished on: $(date --rfc-3339=seconds)"
echo "Exit status: $EXIT_STATUS"
echo "Job ID: $SLURM_JOB_ID"
echo "Job name: $SLURM_JOB_NAME"
echo "Total elapsed time: ${SECONDS} seconds ($(printf '%02d:%02d:%02d' $((SECONDS/3600)) $((SECONDS%3600/60)) $((SECONDS%60))))"
echo "=================================================="

# Exit with the same status as the R script
exit $EXIT_STATUS

