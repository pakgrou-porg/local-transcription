#!/bin/bash
# run_pipeline_cron.sh - Production cron script for audio transcription pipeline
# Location: /opt/transcription/run_pipeline_cron.sh
# Owner: karlm:karlm

set -e

# =============================================================================
# Configuration
# =============================================================================
PROJECT_DIR="/opt/transcription"
VENV_DIR="${PROJECT_DIR}/venv"
LOG_DIR="${PROJECT_DIR}/logs"
LOG_FILE="${LOG_DIR}/pipeline_$(date +\%Y\%m\%d_\%H\%M\%S).log"
LOCK_FILE="/tmp/transcription_pipeline.lock"
PYTHON="${VENV_DIR}/bin/python"

# =============================================================================
# Setup
# =============================================================================

# Create log directory if it doesn't exist
mkdir -p "${LOG_DIR}"

# =============================================================================
# Lock File - Prevent Concurrent Runs
# =============================================================================

if [ -f "${LOCK_FILE}" ]; then
    PID=$(cat "${LOCK_FILE}" 2>/dev/null || echo "unknown")
    echo "$(date): Another instance is running (PID: ${PID}). Exiting." >> "${LOG_FILE}"
    exit 0
fi

# Create lock file with current PID
echo $$ > "${LOCK_FILE}"

# Cleanup lock file on exit (normal or error)
cleanup() {
    rm -f "${LOCK_FILE}"
}
trap cleanup EXIT

# =============================================================================
# Logging Functions
# =============================================================================

log_info() {
    echo "$(date '+%Y-%m-%d %H:%M:%S') - INFO - $1" | tee -a "${LOG_FILE}"
}

log_error() {
    echo "$(date '+%Y-%m-%d %H:%M:%S') - ERROR - $1" | tee -a "${LOG_FILE}" >&2
}

# =============================================================================
# Pre-flight Checks
# =============================================================================

log_info "Starting transcription pipeline"

# Check virtual environment exists
if [ ! -d "${VENV_DIR}" ]; then
    log_error "Virtual environment not found at ${VENV_DIR}"
    exit 1
fi

# Check Python executable exists
if [ ! -x "${PYTHON}" ]; then
    log_error "Python executable not found at ${PYTHON}"
    exit 1
fi

# Check main.py exists
if [ ! -f "${PROJECT_DIR}/main.py" ]; then
    log_error "main.py not found at ${PROJECT_DIR}/main.py"
    exit 1
fi

# Check .env file exists
if [ ! -f "${PROJECT_DIR}/.env" ]; then
    log_error ".env file not found at ${PROJECT_DIR}/.env"
    exit 1
fi

log_info "Pre-flight checks passed"

# =============================================================================
# Run Pipeline
# =============================================================================

cd "${PROJECT_DIR}"

log_info "Changing to directory: ${PROJECT_DIR}"
log_info "Using Python: ${PYTHON}"
log_info "Log file: ${LOG_FILE}"

# Source virtual environment and run pipeline
bash -c "
    source ${VENV_DIR}/bin/activate
    cd ${PROJECT_DIR}
    ${PYTHON} main.py normal
" >> "${LOG_FILE}" 2>&1

EXIT_CODE=$?

# =============================================================================
# Post-Run
# =============================================================================

if [ ${EXIT_CODE} -eq 0 ]; then
    log_info "Pipeline completed successfully"
else
    log_error "Pipeline failed with exit code ${EXIT_CODE}"
fi

log_info "Run complete. Lock file released."

exit ${EXIT_CODE}

