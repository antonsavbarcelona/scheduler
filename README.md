# DCA scheduler

Standalone process that drives the DCA signal source for Tokenoversity-BE. It
does not talk to Postgres or Hyperliquid directly — it only calls the two
internal HTTP routes the API exposes for this purpose:

- `GET /internal/dca/due-strategies` — list active DCA strategies whose
  `next_run_at` is due.
- `POST /internal/dca/strategies/{id}/trigger` — emit one DCA signal for a
  strategy. Idempotent per `idempotencyKey`; the API records it in
  `strategy_signals` and dispatches it through the same pipeline as every
  other signal source.

Both routes require an `X-Internal-Service-Key` header matching the API's
`INTERNAL_SCHEDULER_KEY` environment variable.

## Running

```sh
cp .env.example .env
# edit .env: set API_BASE_URL and INTERNAL_SCHEDULER_KEY to match the API
cargo run
```

The process polls on a fixed interval (`POLL_INTERVAL_SECONDS`, default 60s),
fetches due strategies, and triggers each one. A single strategy failing to
trigger is logged and does not stop the rest of the batch or the next poll
cycle — the API's `CompleteSignal` advances a strategy's schedule regardless
of outcome, so a stuck strategy can't wedge the whole cadence.

## Deploying

This is a separate deployable unit from Tokenoversity-BE — it only needs
outbound HTTP access to the API and the shared `INTERNAL_SCHEDULER_KEY`. Run
it as a long-lived process (systemd unit, container, etc.) rather than a cron
job, since it holds its own poll loop.
