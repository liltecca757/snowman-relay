# Snow Man relay — Render free deployment

Tiny WebSocket relay for Snow Man online play: one player creates a room,
shares the 6-digit code, the friend joins with the code only (no IP).
Python 3 standard library only — no dependencies.

## Render settings (exact)

- Service type: **Web Service**
- Name: `snowman-relay`
- Runtime / Language: **Python 3**
- Region: **Frankfurt** (closest to Morocco)
- Plan / Instance type: **Free**
- Build command: `true` (nothing to install; `requirements.txt` is empty)
- Start command: `python3 relay_server.py`
- Health check path: `/health`
- Environment variables: none needed — Render sets `PORT` automatically and
  the server binds `0.0.0.0:$PORT`.

These settings are also in `render.yaml` (Render Blueprint), so deploying
from a Git repository containing this folder picks them up automatically.

## After deploy

- Health: `https://snowman-relay.onrender.com/health` -> `ok`
  (subdomain may differ; use the URL Render shows)
- Game server URL: `wss://snowman-relay.onrender.com`
  (same host, `wss://` scheme, no port, no path)

Free-plan note: the service sleeps after ~15 minutes without traffic and
the first connection can take about a minute to wake it. During play,
WebSocket traffic keeps it awake.

## Protocol / safety

JSON over WebSocket. `create` -> 6-digit `code`; `join` with code;
`msg` relayed only to the other player in the room, message names
whitelisted, max 2 players/room, 64 KB message cap, 90 msg/s rate limit,
idle timeout 180 s. No credentials stored, no code execution, game logic
stays host-authoritative in the clients.
