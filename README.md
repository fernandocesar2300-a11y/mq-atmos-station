# DSS FIELD · ATMOS engine 22.0

One engine, every DSS event, two products: `status.json` (nowcast) and `field.json` (7-day, ensemble).

    pip install -r requirements.txt
    python -m pytest -q
    python -m atmos.run --event events/mq.yaml --products status,field            # local, no publish
    python -m atmos.run --event events/terranorte.yaml --products field --publish  # FTPS

Secrets (GitHub Actions): FTP_HOST, FTP_USER, FTP_PASS, AEMET_API_KEY (optional), HEALTHCHECK_URL.
Set FTP_ALLOW_PLAIN=1 only if the host refuses TLS; the log says UNENCRYPTED when it falls back.

Layout: `atmos/sources` (Open-Meteo, IPMA, AEMET, NASA) · `atmos/physics` (EEI, heat, storm, microclimate)
· `atmos/consensus.py` · `atmos/products` (status, field) · `atmos/publish` (atomic FTPS, heartbeat)
· `atmos/render` (optional PNG) · `events/*.yaml` · `tests/`.

Contract for consumers: ATMOS_CONTRACT.md.

## Publication targets

1. FTPS to the event's `publish_dir` (see `atmos/publish/ftp.py`).
2. GitHub Pages, branch `gh-pages`, served at `https://atmos.ds2.run/<slug>/status.json` and `field.json`
   (`scripts/publish_pages.sh`, called by the workflow after every engine run). The branch holds a single
   commit rewritten each cycle. The root carries a status page (`web/pages/index.html`) and `events.json`.
   The two targets are independent: either can fail without stopping the other.
   Every cycle computes Mountain Quest (FTPS + Pages) and Terra Norte (Pages only, `/terranorte/`).

## Scheduling

Each workflow run is a loop that executes the engine every 10 minutes. The next run (cron,
a push to `main`, or a manual dispatch) cancels the loop and takes over, so coverage is continuous
and a merge deploys new code within a minute. `repository_dispatch` (`atmos-run`) is also available.

Watchdog: `HEALTHCHECK_URL` secret (healthchecks.io, period 10 min, grace 10 min) alerts when no run completes.
