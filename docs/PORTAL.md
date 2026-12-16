# Web portal

The portal is a static, dependency-free API console. It uses the same origin as the deployment and sends all requests directly from the browser to the public API; no portal service or build step is required.

## Local preview

Serve `portal/` with any static HTTP server:

```sh
python3 -m http.server 8080 --directory portal
```

Open `http://localhost:8080`. The Base URL field defaults to the page origin; change it to a running killapi instance when using a different API port or host. CORS must allow the portal origin when the static server and API are on different origins.

## Production

Copy `portal/` to `/usr/share/killapi/portal/` and reload nginx after deploying `deploy/nginx/killapi.conf`. The `/` location serves `index.html`; `/assets/` serves CSS and JavaScript with one-hour caching. Existing API and SSE locations take precedence over the static fallback.

The portal includes:

- searchable Native, zKillboard, EVE-KILL, stream, and SocketKill endpoint documentation;
- raw-store, search-index, and feed health cards;
- a request workbench with method/path editing, optional bearer token, JSON bodies, response headers, and local request history;
- zKillboard-compatible killmail lookup;
- a live stream demo with Native SSE, EVE-KILL SSE, killmail.stream full/fast, RedisQ, and Socket.IO HTTP polling;
- curl examples, a color-theme toggle, responsive layout, keyboard focus, and reduced-motion support.

The portal never stores bearer tokens on the server. Request history and theme are stored only in the browser. It uses SSE and HTTP polling for the live stream; no WebSocket endpoint is required.

## Verification

Use a real browser for UI checks: endpoint selection, request sending, lookup, SSE events, health polling, and narrow-screen layout. For an isolated preview, serve static assets and mock API responses on the same origin so browser fetches and EventSource use the same base URL.
