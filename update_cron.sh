#!/bin/bash
set -e

PROJECT_DIR="/opt/transcription"
RUNNER="$PROJECT_DIR/run_pipeline_cron.sh"

echo "Updating cron schedule..."

# Define the new schedule: 
# Every 5 and 35 minute past the hour
# Hours 8 AM (8) to 7 PM (19)
# Monday (1) to Friday (5)
NEW_ENTRY="5,35 8-19 * * 1-5 $RUNNER"

# Remove old transcription entry and add the new one
EXISTING_CRON=$(crontab -l 2>/dev/null | grep -v '# transcription-pipeline' || true)

# Combine existing cron jobs + new specific entry
echo "$EXISTING_CRON" > /tmp/crontab_tmp.txt
echo "$NEW_ENTRY # transcription-pipeline" >> /tmp/crontab_tmp.txt

# Install the combined crontab
crontab /tmp/crontab_tmp.txt
rm /tmp/crontab_tmp.txt

echo "Cron updated successfully."
echo "New Schedule:"
crontab -l | grep transcription

