# PCSM Dashboard

A small web dashboard for **Percona ClusterSync for MongoDB** (PCSM). It is one Python file that uses only the standard library (Python 3.8+), so there is nothing to install.

> Community project, not an official Percona product or supported by Percona.

![PCSM Dashboard: a running migration with the initial sync complete and ready to cut over](docs/screenshot.png)

*Screenshot with a simulated PCSM: initial sync done, live changes being applied, ready to cut over. A second instance (`dr-site`) is unreachable. Dark theme: [docs/screenshot-dark.png](docs/screenshot-dark.png).*

## Quick start

```bash
git clone https://github.com/deepakraib/pcsm-dashboard.git
cd pcsm-dashboard
python3 pcsm_dashboard.py --pcsm prod=http://<pcsm-host>:2242 --read-only
```

Open <http://127.0.0.1:8080>. `--read-only` only watches PCSM; leave it out (and set a token, see below) to get the control buttons.

Requirements: Python 3.8 or newer, and network access from this host to the PCSM HTTP port (2242 by default). Nothing else is installed.

## Documentation

| Document | What is in it |
|---|---|
| This README | Features, options, token, security model, verified PCSM behaviour |
| [TEST-PROCEDURE.md](TEST-PROCEDURE.md) | Step-by-step walkthrough: build a small Docker lab, try every feature by hand, run the security checks, expected result for each step |
| [tests/README.md](tests/README.md) | The automated test suites and how to run them |
| [SECURITY.md](SECURITY.md) | How to report a vulnerability, and what is in scope |
| [CONTRIBUTING.md](CONTRIBUTING.md) | Rules for changes, running the tests, what never to commit |
| [CHANGELOG.md](CHANGELOG.md) | Release notes |

## What it does

**Monitoring**
- State, replication lag, events read/applied, apply rate and queue size
- Initial clone progress: cloned vs estimated bytes, throughput, ETA
- Charts of lag, apply rate and clone throughput for the last 1440 polls, i.e. 2 hours at the default 5 s interval (kept in memory)
- Finalization details, including the table of indexes that did not finalize cleanly
- HA role and members, when the PCSM version reports them
- Several PCSM instances at once, one tab each

**Control**
- Start with include/exclude namespaces, pause-on-initial-sync, and clone/replication tuning (PCSM 0.8+)
- Pause, Resume, Resume from failure, and Finalize (you must type the target name to confirm)
- Buttons follow PCSM's state rules (checked against the PCSM 1.0 and 1.1 source and binaries). PCSM still has the final say, and any refusal is shown.
- Every action is written to an audit log (`pcsm-dashboard-audit.jsonl`), shown in the **Dashboard actions** card

**PCSM log** (optional, `--pcsm-log`)
- Shows pcsm's own log in the page, so you do not need a terminal for it: follows `docker logs`, `journalctl` or a log file on the dashboard host
- Level filter (all / warnings and errors / errors), text filter, follow mode, copy; the dashboard's own `GET /status` polls are hidden by default
- Reads pcsm's console format (colours removed) and `--log-json`; keeps the last 2000 lines per PCSM in memory
- Passwords in `mongodb://user:password@` URIs are masked before a line is stored

**Guidance:** short hints for each state, e.g. when it is safe to cut over, or what a failure means.

**Interface:** a lifecycle stepper (Idle → Clone → Catch-up → In sync → Finalizing → Finalized), charts with gridlines and hover values, light and dark themes (follows the system, or switch with the button at the top right), and a one-click copy of the raw `/status`. Everything is inline in the page: no external scripts, fonts or images, so it works offline and under a strict Content-Security-Policy.

## Run

```bash
# on a host that can reach the PCSM HTTP port (default 2242)
python3 pcsm_dashboard.py --pcsm prod=http://10.0.0.5:2242
# then open http://127.0.0.1:8080  (use an SSH tunnel: ssh -L 8080:127.0.0.1:8080 host)
```

| Option | Default | Meaning |
|---|---|---|
| `--pcsm NAME=URL` | `local=http://localhost:2242` | PCSM to watch, repeatable |
| `--listen` | `127.0.0.1:8080` | dashboard address |
| `--interval` | `5` | poll seconds |
| `--token` / `PCSM_DASHBOARD_TOKEN` | none | token required for control actions |
| `--generate-token` | off | create a random token and print it once at startup |
| `--read-only` | off | monitor only |
| `--allow-host NAME` | — | extra Host name the browser uses (repeatable) |
| `--insecure-no-token` | off | allow controls on a network address without a token |
| `--audit-log` | `pcsm-dashboard-audit.jsonl` | `''` disables it |
| `--pcsm-log NAME=SOURCE` | none | show this PCSM's log; SOURCE is `docker:CONTAINER`, `journal:UNIT` or `file:PATH` (repeatable) |

### Showing the PCSM log

The PCSM HTTP API has no log endpoint, so the dashboard reads the log on its own host. pcsm must run on the same host as the dashboard, or write to a file the dashboard can read.

```bash
python3 pcsm_dashboard.py --pcsm prod=http://localhost:2242 --pcsm-log prod=docker:pcsm        # Docker container
python3 pcsm_dashboard.py --pcsm prod=http://localhost:2242 --pcsm-log prod=journal:pcsm       # systemd unit
python3 pcsm_dashboard.py --pcsm prod=http://localhost:2242 --pcsm-log prod=file:/var/log/pcsm.log
```

The user running the dashboard needs read access: membership of the `docker` group for `docker:`, of `systemd-journal` (or `adm`) for `journal:`, or read permission on the file. If the source cannot be read, the card shows the reason (for example `No such container`) and the dashboard retries every 5 s. A restarted container or rotated file is followed without repeating lines.

## Getting the token

The dashboard does not issue tokens. **Whoever starts the dashboard chooses it**, in one of three ways:

```bash
python3 pcsm_dashboard.py --pcsm prod=http://10.0.0.5:2242 --token 'S0me-long-secret'   # visible in `ps`
PCSM_DASHBOARD_TOKEN='S0me-long-secret' python3 pcsm_dashboard.py --pcsm prod=...        # preferred
python3 pcsm_dashboard.py --pcsm prod=... --generate-token                             # prints a random one
```

The startup output says which one is in use. Give the token only to the people allowed to start, pause or finalize replication. In the page, they enter it in the **lock bar** under the tabs and click **Unlock**. The token is checked right away and kept only in that browser tab (it is gone after a reload). Monitoring never needs the token.

The label before `=` in `--pcsm prod=...` is just the dashboard's name for that PCSM instance. It is not a MongoDB cluster name. Finalize asks you to type it to confirm.

## Security

PCSM's own HTTP API has **no authentication**, and pcsm listens on localhost by default. Keep it that way. Run the dashboard on the PCSM host and reach it through an SSH tunnel (`ssh -L 8080:127.0.0.1:8080 host`).

Built-in protections:
- **DNS-rebinding defence.** Requests are answered only when the `Host` header is `localhost`, `127.0.0.1`, `::1` or the `--listen` address. Add other names with `--allow-host NAME`.
- **Cross-site protection.** POSTs carrying a foreign `Origin` or any `Sec-Fetch-Site` other than `same-origin`/`none` are refused. The page cannot be framed (`X-Frame-Options: DENY`, CSP `frame-ancestors 'none'`).
- **Content-Security-Policy.** Only the page's own script (pinned by hash) runs; no inline handlers, no third-party loads, `connect-src 'self'`.
- **Untrusted PCSM data.** Everything read from PCSM is bounded before it is stored or served again: replies are capped at 4 MiB, nesting at 32 levels, strings at 2000 characters, and non-finite numbers (`NaN`, `Infinity`, in JSON or in `/metrics`) are dropped. In the page, text is HTML-escaped and numbers are type-checked. Redirects from PCSM are not followed. Tested with hostile replies (deep nesting, huge strings, wrong types, objects in place of strings) without breaking the page.
- **Token checks.** `--token` / `PCSM_DASHBOARD_TOKEN` is required for control actions and is compared in constant time. A wrong token is logged to stderr (time, client IP) and answered after 1 s; after 10 wrong tokens within 60 s every control request gets HTTP 429 until the minute passes (this also briefly locks out the real operator during an attack). Use a long token (`--generate-token`); the dashboard warns below 16 characters.
- **Safe network defaults.** Binding to a non-loopback address with controls enabled and no token is refused, unless you pass `--insecure-no-token`.
- **Request limits.** Bodies are limited to 64 KiB and 32 levels of nesting, need `Content-Length` (no chunked), and must be a JSON object. At most 64 connections are served at once, and a client that sends nothing for 15 s is dropped.
- **PCSM log source is fixed at startup.** The command (`docker logs`, `journalctl`) and its arguments come only from `--pcsm-log`, never from a request, and are run without a shell; container and unit names are checked against a strict pattern. Passwords in MongoDB URIs are masked, but other secrets that pcsm might log are not: leave `--pcsm-log` off on a dashboard that people without access to the PCSM host can open.
- **Audit log.** Mode 0600 (tightened if an existing file is looser). The dashboard refuses a log path that is a symlink, FIFO or other non-regular file, or that is owned by another user. Use an absolute path (the default is relative to the current directory).

Limits to know:
- **Monitoring is open.** Without a token anyone who can reach the dashboard port can read status, PCSM URLs, namespaces, the action log and the PCSM log (when `--pcsm-log` is set); the token protects only control actions. On a network address, restrict access (firewall, SSH tunnel, or `--read-only` plus a separate local dashboard for control).
- **PCSM URLs must not contain credentials** (PCSM has no login); the dashboard refuses `user:password@` URLs, because they would be shown to everyone who can open the page.
- **PCSM's own port is not protected by the dashboard.** Any local user on the PCSM host can call PCSM directly. Never tunnel or expose port 2242 to a browser.
- **The audit log records the client IP, not a person.** Behind an SSH tunnel or proxy every entry shows 127.0.0.1, and the token is shared.
- **No TLS.** If you expose the dashboard beyond localhost, use SSH, or a TLS reverse proxy that forwards the original Host (nginx: `proxy_set_header Host $http_host;`, which keeps the port) and add that name with `--allow-host`. Otherwise POSTs are refused as cross-origin, and the token crosses the network in clear text without TLS.

## Notes (verified against the real PCSM binaries)

- `reset` is CLI-only (`pcsm reset --target <uri>`, with pcsm stopped). The dashboard cannot do it.
- **Start** is accepted from `idle`, `finalized`, and `failed` before the clone finished. From `finalized` or a failed clone it is a **full re-clone**. From any state, including `idle`, the clone drops every target collection in scope that has the same name as a source collection before re-creating it; the dashboard warns before sending Start.
- **Failed after the clone** (e.g. `change replication: oplog history is lost`): Start is refused (`already running`), and *Resume from failure* returns ok but PCSM fails again; the dashboard warns about that. Recovery: stop pcsm, `pcsm reset --target ...`, start pcsm, Start.
- **Failed during the clone**, two cases:
  - pcsm restarted mid-clone (`initial clone interrupted by failover and is not resumable`, `cloneCompleted: false`): only Start works.
  - The clone itself failed (error starting `clone:`, e.g. target down), or change replication could not start right after it (`start change replication: ...`). PCSM still reports `cloneCompleted: true`, and refuses both Start and Resume from failure. Only `pcsm reset` and then Start works. The dashboard shows that path and disables the buttons.
- **Interrupted Finalize** (failover or restart while `finalizing`, no `finalization` details in `/status`): PCSM 1.1 resumes it when Finalize is sent again, so the dashboard enables Finalize there. **PCSM 1.0.0 cannot resume it, and Finalize there blocks pcsm (and its `/status`) until pcsm is restarted** (from the 1.0.0 source: after a restart Finalize waits for a replication run that never starts; 1.1 fixed this). The dashboard cannot tell 1.0 from 1.1, so its hint and Finalize prompt warn about it.
- **PCSM 1.0.0, restart while `paused`:** the same hang applies to Finalize. Press **Resume** first, then Finalize.
- **PCSM 1.0 HA:** a STANDBY instance answers `/status` with HTTP 409 `not_active`; the dashboard shows it as **STANDBY** with PCSM's message. After pcsm is killed, the restarted instance stays STANDBY until the old lease expires, then becomes ACTIVE. If the target cluster is unreachable, the instance demotes itself to STANDBY.
- Pause and Finalize are refused by PCSM during the initial clone (1.0 and 1.1), so the dashboard enables them only once the clone (pause) / initial sync (finalize) is done.
- **PCSM 1.1:** new `pausing` state; new start options `targetWriteConcern` (`majority` or a positive number) and `cloneSkipPresplit` (1.0 and older accept them but silently ignore them); Finalize from `running` pauses first, as in 1.0, but 1.1 shows it (`running → pausing → finalizing → finalized`); `--ha-lease-ttl` (min 10s) — with two instances, killing the ACTIVE one let the STANDBY take over in ~12s and replication continued.
- The `percona/percona-clustersync-mongodb` image entrypoint requires both URIs even for `reset`: use `docker run --entrypoint pcsm <image> reset --target <uri>`.
- Tuning fields: 0.7 accepts them but silently ignores them; 0.8+ applies them. `cloneReadBatchSize` minimum is 16 MiB.

## Tested

| Suite | Result |
|---|---|
| API / security (mock PCSM): routing, bad JSON, NaN/Infinity, deep nesting, chunked, token check and rate limit, read-only, cross-origin, DNS rebinding, body limits, CSP and framing headers, junk, hostile and hanging PCSM, redirects, audit persistence, permissions and symlink/FIFO refusal, startup validation, PCSM log pane (file source, ANSI and JSON formats, password masking, rotation, bad sources) | 92/92 |
| Browser UI (headless Chrome, real clicks): every state's buttons and hints, HA, STANDBY, unreachable, XSS escaping, start form, finalize confirm, error toasts, 1.1 options, token lock bar, hostile PCSM field types, interrupted finalize, clone-error and replication-start-error paths | 74/74 |
| Real PCSM 1.0.0 + PSMDB 8.0 (one-off lab run, script not included): clone progress/ETA, filters, pause-on-initial-sync, live writes, oplog-loss failure, mid-clone restart, re-clone, finalize | 41/41 |
| PCSM 0.7 / 0.8 / 0.9 / 1.0 lifecycle (one-off lab run, script not included) | 44/44 |
| Real PCSM 1.1.0 (`tests/real11.py`, `tests/real11_ha.py`): 1.1 options, clone/finalize refusals, pause-on-initial-sync, pausing/finalizing, oplog-loss failure, mid-clone restart, two-instance HA failover | all scenarios pass |
| UI replay of `/status` bodies captured from real 1.1.0 (`tests/replay11.py`) | 23/23 |

Re-run the offline suites with `tests/run.sh` (mock PCSM + DevTools-protocol client, no dependencies; needs `google-chrome`). See [tests/README.md](tests/README.md). To try everything by hand on a real PCSM, follow [TEST-PROCEDURE.md](TEST-PROCEDURE.md).

## Contributing, security, license

- Contributions: see [CONTRIBUTING.md](CONTRIBUTING.md). Changes are listed in [CHANGELOG.md](CHANGELOG.md).
- Security problems: report them privately as described in [SECURITY.md](SECURITY.md), not in a public issue.
- License: [Apache License 2.0](LICENSE).
