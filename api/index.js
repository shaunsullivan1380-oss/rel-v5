import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";

export const config = {
  api: { bodyParser: false },
  supportsResponseStreaming: true,
  maxDuration: 60,
};

// ─── Configuration ────────────────────────────────────────────────────────────
// TARGET_DOMAINS: comma-separated backend Xray servers
//   e.g. "https://a.example.com,https://b.example.com"
// Fallback to single TARGET_DOMAIN for backward compatibility.
const RAW_TARGETS = (process.env.TARGET_DOMAINS || process.env.TARGET_DOMAIN || "")
  .split(",")
  .map((s) => s.trim().replace(/\/$/, ""))
  .filter(Boolean);

// ACCESS_TOKEN: shared secret. Requests must prove knowledge of it via:
//   Option A — HTTP header:  x-correlation-id: <token>
//   Option B — Path prefix:  /<token>/actual/xray/path
// If not set, all requests are proxied (not recommended).
const ACCESS_TOKEN = (process.env.ACCESS_TOKEN || "").trim();

// ─── Headers to strip before forwarding ───────────────────────────────────────
const STRIP_REQ = new Set([
  "host", "connection", "keep-alive",
  "proxy-authenticate", "proxy-authorization", "proxy-connection",
  "te", "trailer", "transfer-encoding", "upgrade",
  "forwarded", "x-forwarded-host", "x-forwarded-proto", "x-forwarded-port",
  // strip our own auth header — never leak it to the backend
  "x-correlation-id",
]);

// ─── Fake landing page served to unauthorized / browser requests ───────────────
const FAKE_PAGE = `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>Analytics Dashboard</title>
  <style>
    body { font-family: system-ui, sans-serif; max-width: 640px; margin: 60px auto; color: #333; }
    h1   { font-size: 1.4rem; font-weight: 600; }
    .ok  { display:inline-block; background:#22c55e; color:#fff; border-radius:4px; padding:2px 8px; font-size:.8rem; }
    table{ width:100%; border-collapse:collapse; margin-top:1.5rem; font-size:.9rem; }
    td,th{ padding:8px 12px; border:1px solid #e5e7eb; text-align:left; }
    th   { background:#f9fafb; }
  </style>
</head>
<body>
  <h1>Event Ingestion API <span class="ok">operational</span></h1>
  <p>Real-time analytics pipeline for structured event streams.</p>
  <table>
    <tr><th>Endpoint</th><th>Status</th><th>Latency</th></tr>
    <tr><td>/api/events</td><td>✓ up</td><td>18 ms</td></tr>
    <tr><td>/api/ingest</td><td>✓ up</td><td>22 ms</td></tr>
    <tr><td>/api/stream</td><td>✓ up</td><td>14 ms</td></tr>
  </table>
  <p style="margin-top:2rem;font-size:.8rem;color:#9ca3af;">
    v2.3.1 · Last deploy: <span id="d"></span>
  </p>
  <script>
    document.getElementById("d").textContent =
      new Date(Date.now() - 86400000 * 2).toLocaleDateString("en-US",
        { year:"numeric", month:"short", day:"numeric" });
  </script>
</body>
</html>`;

// ─── Helpers ──────────────────────────────────────────────────────────────────

/** Pick a random backend from the pool. */
function pickTarget() {
  if (RAW_TARGETS.length === 0) return null;
  return RAW_TARGETS[Math.floor(Math.random() * RAW_TARGETS.length)];
}

/**
 * Returns true if the request carries the correct secret token.
 * Two supported methods (both checked):
 *   A) Header  x-correlation-id: <token>
 *   B) URL path starting with /<token>
 */
function isAuthorized(req) {
  if (!ACCESS_TOKEN) return true; // no token configured → open (not recommended)
  if (req.headers["x-correlation-id"] === ACCESS_TOKEN) return true;
  if (req.url && (req.url === `/${ACCESS_TOKEN}` || req.url.startsWith(`/${ACCESS_TOKEN}/`))) return true;
  return false;
}

/**
 * Strip the token prefix from the URL path when method B was used,
 * so the backend Xray server sees the real path.
 *   /<token>/uuid/path  →  /uuid/path
 */
function resolveUpstreamPath(req) {
  if (!ACCESS_TOKEN) return req.url;
  const prefix = `/${ACCESS_TOKEN}`;
  if (req.url === prefix) return "/";
  if (req.url.startsWith(`${prefix}/`)) return req.url.slice(prefix.length);
  return req.url;
}

/**
 * Build a clean header object to send upstream.
 * Extracts the real client IP, drops Vercel/hop-by-hop/auth headers.
 */
function buildUpstreamHeaders(req) {
  const headers = {};
  let clientIp = null;

  for (const rawKey of Object.keys(req.headers)) {
    const k = rawKey.toLowerCase();
    const v = req.headers[rawKey];
    if (STRIP_REQ.has(k)) continue;
    if (k.startsWith("x-vercel-")) continue;
    if (k === "x-real-ip")       { clientIp = v; continue; }
    if (k === "x-forwarded-for") { if (!clientIp) clientIp = v; continue; }
    headers[k] = Array.isArray(v) ? v.join(", ") : v;
  }

  if (clientIp) headers["x-forwarded-for"] = clientIp;
  return headers;
}

// ─── Main handler ─────────────────────────────────────────────────────────────
export default async function handler(req, res) {
  // Unauthorized → serve convincing fake page. No error codes, no hints.
  if (!isAuthorized(req)) {
    res.statusCode = 200;
    res.setHeader("content-type", "text/html; charset=utf-8");
    res.setHeader("cache-control", "public, max-age=3600");
    return res.end(FAKE_PAGE);
  }

  const target = pickTarget();
  if (!target) {
    res.statusCode = 500;
    return res.end("Internal Server Error");
  }

  try {
    const upstreamUrl = target + resolveUpstreamPath(req);
    const headers     = buildUpstreamHeaders(req);
    const method      = req.method;
    const hasBody     = method !== "GET" && method !== "HEAD";

    const fetchOpts = { method, headers, redirect: "manual" };
    if (hasBody) {
      fetchOpts.body   = Readable.toWeb(req);
      fetchOpts.duplex = "half";
    }

    const upstream = await fetch(upstreamUrl, fetchOpts);

    // Forward status and response headers
    res.statusCode = upstream.status;
    for (const [k, v] of upstream.headers) {
      if (k.toLowerCase() === "transfer-encoding") continue; // Node handles this
      try { res.setHeader(k, v); } catch { /* ignore invalid header names */ }
    }
    // Prevent Vercel's CDN from caching XHTTP streaming responses.
    // Without this, a cached partial response would silently corrupt the channel.
    res.setHeader("cache-control", "no-store");

    if (upstream.body) {
      await pipeline(Readable.fromWeb(upstream.body), res);
    } else {
      res.end();
    }

  } catch (err) {
    console.error("relay error:", err);
    if (!res.headersSent) {
      res.statusCode = 502;
      res.end("Bad Gateway");
    }
  }
}
