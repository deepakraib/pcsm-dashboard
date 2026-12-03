# Contributing

Issues and pull requests are welcome.

## Ground rules

- **One file, standard library only.** `pcsm_dashboard.py` must keep running on a plain Python 3.8+ with nothing to install. Do not add third-party packages, external JavaScript or CSS, or web fonts.
- **Python 3.8 syntax.** No `match`, no `X | Y` type unions, no `str.removeprefix`.
- **Treat everything from PCSM as untrusted.** Server side: pass it through `bounded()` / `text()` / `num()`. Page side: build HTML only with `esc()`, and read fields through `clean()`.
- **Inline script changes are fine.** The CSP hash is computed at startup from the page's `<script>` block, so there is nothing to update by hand.
- **Button rules follow PCSM.** If you change when a button is enabled, cite the PCSM source (`pcsm/pcsm.go`) or a real run that shows PCSM accepts the action in that state.

## Tests

Run the offline suites before opening a pull request:

```bash
cd tests && ./run.sh 2>/dev/null | grep -E '^(FAIL|TOTAL)'
```

Every line must be `TOTAL n / n`. The suites need `google-chrome` (headless) and about 1 GB of free RAM. Add a check for each bug you fix or behaviour you add: `tests/api_test.py` for the HTTP API and security, `tests/ui_test.py` for the page.

Changes to the state handling should also be tried against a real PCSM. See `TEST-PROCEDURE.md` for a small Docker lab.

## Do not commit

- audit logs (`pcsm-dashboard-audit.jsonl`) or screenshots
- `/status` captures from real systems unless hostnames, instance IDs, URIs and namespaces are replaced (see `tests/fixtures/`)
- tokens, connection strings with passwords, or customer data of any kind
