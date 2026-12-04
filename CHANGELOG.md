# Changelog

## 0.3.0

- New **PCSM log** card: shows pcsm's own log in the page, read on the dashboard host from `docker logs`, `journalctl` or a log file (`--pcsm-log NAME=docker:CONTAINER|journal:UNIT|file:PATH`). Level and text filters, follow mode, copy, the dashboard's own `/status` polls hidden by default. Passwords in MongoDB URIs are masked. Follows restarted containers and rotated files without repeating lines.
- The **Action log** card is now called **Dashboard actions**, with a line saying that it lists the actions sent from the dashboard, not PCSM's log.

## 0.2.0

- New interface: migration lifecycle stepper, KPI cards with icons, charts with gridlines, axis labels and hover values, light/dark/auto theme switch, live indicator, icon buttons, copy button for the raw `/status`, keyboard-accessible tabs. Still one file with everything inline (no external assets).
- `tests/run.sh` stops with a clear `FAIL` line if a test port is already in use.

## 0.1.1

- Renamed from PCSM Console to **PCSM Dashboard**: the script is now `pcsm_dashboard.py`, the token variable `PCSM_DASHBOARD_TOKEN`, the token header `X-Dashboard-Token`, and the default audit log `pcsm-dashboard-audit.jsonl`.

## 0.1.0 (first public release)

- Monitor one or more PCSM instances: state, lag, events, apply rate, initial clone progress and ETA, 2-hour charts, finalization details, HA role.
- Control actions: Start (filters, pause-on-initial-sync, tuning, 1.1 `targetWriteConcern` and `cloneSkipPresplit`), Pause, Resume, Resume from failure, Finalize with typed confirmation.
- Buttons and hints follow the state rules of PCSM 0.7 to 1.1, including clone-error, interrupted-finalize and HA standby cases.
- Security: control token with lock bar and rate limit, read-only mode, Host allowlist, same-origin checks, CSP, body and connection limits, untrusted-data bounding, audit log (0600, no symlinks).
- Offline test suites (mock PCSM + headless Chrome) and a reproducible lab procedure.
