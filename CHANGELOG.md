# Changelog

## 0.1.1

- Renamed from PCSM Console to **PCSM Dashboard**: the script is now `pcsm_dashboard.py`, the token variable `PCSM_DASHBOARD_TOKEN`, the token header `X-Dashboard-Token`, and the default audit log `pcsm-dashboard-audit.jsonl`.

## 0.1.0 (first public release)

- Monitor one or more PCSM instances: state, lag, events, apply rate, initial clone progress and ETA, 2-hour charts, finalization details, HA role.
- Control actions: Start (filters, pause-on-initial-sync, tuning, 1.1 `targetWriteConcern` and `cloneSkipPresplit`), Pause, Resume, Resume from failure, Finalize with typed confirmation.
- Buttons and hints follow the state rules of PCSM 0.7 to 1.1, including clone-error, interrupted-finalize and HA standby cases.
- Security: control token with lock bar and rate limit, read-only mode, Host allowlist, same-origin checks, CSP, body and connection limits, untrusted-data bounding, audit log (0600, no symlinks).
- Offline test suites (mock PCSM + headless Chrome) and a reproducible lab procedure.
