# Tests

## Offline (no databases needed)
```bash
./run.sh
```
Starts a mock PCSM (`mock_pcsm.py`, port 2401) and four dashboards (8101 open, 8102 with a token, 8103 read-only, 8104 token rate-limit test), then runs (it also uses port 8109 for startup-refusal checks and 9333/9360 for headless Chrome):
- `api_test.py`: HTTP API and security checks.
- `ui_test.py`: the page in headless Chrome (`google-chrome` required), driven through the DevTools protocol (`cdp.py`).
- `replay11.py`: replays `/status` replies captured from real PCSM 1.1.0 (`fixtures/`) and checks the page.

## Against real PCSM (Docker, about 1.5 GB RAM)
`real11.py` and `real11_ha.py` drive PCSM 1.1.0 (`percona/percona-clustersync-mongodb:1.1.0`, containers `pcsm11-a` / `pcsm11-b`, ports 2299 / 2300) against PSMDB 8.0 source/target replica sets on ports 27191 / 27192.

1. Build the source and target as in `../TEST-PROCEDURE.md` Part B, steps B2 to B4 (containers `pcsm-demo-src` / `pcsm-demo-tgt`). Skip B5: the scripts start pcsm themselves. If your containers have other names, set `SRC_CT` and `TGT_CT`.
2. Start a dashboard for the two pcsm instances, then run the scripts from this folder:
```bash
python3 ../pcsm_dashboard.py --pcsm a=http://localhost:2299 --pcsm b=http://localhost:2300 \
  --listen 127.0.0.1:8099 --interval 1 --audit-log ''
python3 real11.py "$(mktemp -d)"       # lifecycle, failures, restart
python3 real11_ha.py "$(mktemp -d)"    # two-instance HA failover
```
Optional: `MIN_MEM_KB=4250000` makes the scripts stop their containers and exit if free RAM drops below that.

The scripts reset the target (drop user databases, `pcsm reset`) between scenarios: use a throwaway lab only.
