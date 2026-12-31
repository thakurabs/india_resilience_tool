#!/usr/bin/env bash
# ReEWS daily job launcher for the workstation scheduler (CHG-1019, option A).
#
# Windows Task Scheduler starts it through WSL at about 01:45 IST:
#   wsl.exe -d Ubuntu-24.04 -- bash /mnt/d/projects/india_resilience_tool/early_warning/run_daily.sh
# Extra arguments are passed to daily_update (e.g. --no-publish for a test). The job writes its own
# log under <EWS_DATA_DIR>/daily/logs/; this file only records the start, the exit code and anything
# the job prints before its log opens.
set -u
REPO=/mnt/d/projects/india_resilience_tool
PY="$HOME/.venvs/ews/bin/python"
export EWS_DATA_DIR="${EWS_DATA_DIR:-/mnt/d/projects/emergency_warning_system/data}"
LAUNCH_LOG="$EWS_DATA_DIR/daily/logs/launcher.log"
mkdir -p "$(dirname "$LAUNCH_LOG")"

cd "$REPO" || { echo "$(date -u +%FT%TZ) cannot cd to $REPO" >>"$LAUNCH_LOG"; exit 1; }
echo "$(date -u +%FT%TZ) start: daily_update --apply $*" >>"$LAUNCH_LOG"
"$PY" -m early_warning.daily_update --apply "$@" >>"$LAUNCH_LOG.out" 2>&1
rc=$?
echo "$(date -u +%FT%TZ) exit $rc" >>"$LAUNCH_LOG"
exit $rc
