# Off-VPS Uptime Check (Cloudflare Worker)

Stateless Cloudflare Worker that probes the frontend's `GET /health` endpoint every 5 minutes on a Cron Trigger and posts a JSON alert to `WEBHOOK_URL` on timeout, network failure, non-200 status, or unexpected response body.

## Configuration

| Variable | Kind | Default | Purpose |
| --- | --- | --- | --- |
| `HEALTH_URL` | `wrangler.toml` `[vars]` | `https://example.com/health` | Public `/health` URL to probe (`GET`, no redirects followed). |
| `HEALTH_TIMEOUT_MS` | `wrangler.toml` `[vars]` | `10000` | Probe timeout in milliseconds. |
| `WEBHOOK_URL` | Worker secret | _(unset — logs only)_ | HTTPS webhook URL notified on failure. Never commit this value. |

## Deploy

1. Edit `HEALTH_URL` in `wrangler.toml`.
2. Authenticate and configure the secret:

   ```sh
   cd ops/uptime-worker
   npx wrangler login
   npx wrangler secret put WEBHOOK_URL
   ```

3. Deploy:

   ```sh
   npx wrangler deploy
   ```

## Local test

```sh
cd ops/uptime-worker
npx wrangler dev --test-scheduled
# In another shell:
curl "http://localhost:8787/__scheduled"
```

## Alert payload

On failure, the Worker sends a `POST` request (`Content-Type: application/json`) to `WEBHOOK_URL`:

```json
{
  "service": "ztm-frontend",
  "event": "health_check_failed",
  "health_url": "https://example.com/health",
  "checked_at": "2026-07-14T12:05:00.000Z",
  "failure": "http_error",
  "http_status": 503,
  "reason": "stale_export",
  "exported_at": null,
  "latency_ms": 42
}
```

`failure` is one of `timeout`, `fetch_error`, `http_error`, or `invalid_body`. Because the Worker is stateless, it repeats the alert on each 5-minute run until `/health` recovers.
