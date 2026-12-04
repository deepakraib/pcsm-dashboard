#!/bin/bash
# Offline test suites: mock PCSM + 4 dashboards, API checks, then headless-Chrome UI checks.
# Stops everything it started on exit, Ctrl+C or Ctrl+Z.
cd "$(dirname "$0")"
for p in 2401 8101 8102 8103 8104 8109 9333 9360; do  # a leftover test process would answer instead of ours
  if (exec 3<>/dev/tcp/127.0.0.1/$p) 2>/dev/null; then echo "FAIL port $p is already in use (an earlier test run still running?): stop it and retry"; exit 1; fi
done
D=$(mktemp -d); C=../pcsm_dashboard.py; PIDS=()
cleanup() { kill -9 "${PIDS[@]}" 2>/dev/null; pkill -9 -f "user-data-dir=.*/pcsm-dashboard-cdp-"; rm -rf "${TMPDIR:-/tmp}"/pcsm-dashboard-cdp-* 2>/dev/null; }
trap cleanup EXIT; trap 'exit 130' INT TERM; trap 'echo " (Ctrl+Z: stopping test run)"; exit 148' TSTP
python3 mock_pcsm.py 2401 2>/dev/null & PIDS+=($!)
python3 $C --pcsm m=http://127.0.0.1:2401 --listen 127.0.0.1:8101 --interval 1 --audit-log $D/a1.jsonl >/dev/null 2>&1 & PIDS+=($!)
PCSM_DASHBOARD_TOKEN=s3cret python3 $C --pcsm m=http://127.0.0.1:2401 --listen 127.0.0.1:8102 --audit-log '' >/dev/null 2>&1 & PIDS+=($!)
python3 $C --pcsm m=http://127.0.0.1:2401 --listen 127.0.0.1:8103 --read-only --audit-log '' >/dev/null 2>&1 & PIDS+=($!)
PCSM_DASHBOARD_TOKEN=rl python3 $C --pcsm m=http://127.0.0.1:2401 --listen 127.0.0.1:8104 --audit-log '' >/dev/null 2>&1 & PIDS+=($!)
sleep 2; python3 api_test.py $D/a1.jsonl; python3 ui_test.py $D; python3 replay11.py $D
echo "screenshots in $D"
