# Security policy

## Reporting a vulnerability

Please **do not open a public issue** for a security problem.

Use GitHub's private reporting instead: on the repository page, open the **Security** tab and click **Report a vulnerability**. Include:

- the dashboard version or commit, the Python version and the PCSM version
- the command line you started the dashboard with (replace real hosts and tokens)
- the steps or the request that shows the problem, and what an attacker gains

You should get a first reply within a few working days. A fix is released before the details are made public.

## Scope

In scope: `pcsm_dashboard.py`, i.e. the web dashboard, its HTTP API, the token check, the audit log and the handling of data received from PCSM.

Out of scope:
- PCSM itself and its HTTP port (2242). PCSM has no authentication, so anyone who can reach that port can control it without going through this dashboard. Report PCSM issues to Percona: <https://perconadev.atlassian.net/>.
- Deployments that ignore the documented limits: listening on a network address without a token (`--insecure-no-token`), or exposing the dashboard without TLS. See the **Security** section of the README.

## Supported versions

Only the latest release on the `main` branch gets security fixes.
