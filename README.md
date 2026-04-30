# Event Ingestion API

A lightweight serverless event ingestion pipeline built on Vercel. Accepts structured
event streams and forwards them to a configurable analytics backend.

## Deploy

[![Deploy with Vercel](https://vercel.com/button)](https://vercel.com/new)

## Environment Variables

| Variable | Required | Description |
|---|---|---|
| `TARGET_DOMAINS` | Yes | Comma-separated list of backend URLs, e.g. `https://api.example.com` |
| `ACCESS_TOKEN` | Recommended | Shared secret for authenticated ingestion endpoints |

## Usage

```
POST /api/events
x-correlation-id: <your-token>
Content-Type: application/json

{ "event": "page_view", "ts": 1714000000 }
```

## License

MIT
