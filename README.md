# Scholar's Mate — Site Server

Hosts the game and introduces co-op players to each other. Gameplay itself
runs peer-to-peer (WebRTC) between the two players' browsers — this server
only handles room codes, so the free tier is plenty.

## What it does
- `GET /` — landing page (Play Solo / Host Co-op / Join Friend)
- `GET /game.html` — the game (exported build replaces the placeholder)
- `GET /healthz` — health check for Render
- `WS /signal` — signaling: `create` → 6-char room code, `join` by code,
  then `offer` / `answer` / `ice` relay between the two players.
  Seed + host name travel with the room. Max 2 players per room,
  rooms expire after 30 idle minutes, per-IP rate limits on all actions.

Zero dependencies — plain Node (>= 18), hand-rolled WebSocket. Nothing to
install, nothing to pay for.

## Deploy on Render (free)
1. Push this folder to a GitHub repo (its own repo, game-branded).
2. Render dashboard → New → Blueprint → pick the repo. `render.yaml`
   creates the free web service named `scholars-mate`
   (address: `https://scholars-mate.onrender.com`; if the name is taken,
   change `name:` in render.yaml, e.g. `scholars-mate-game`).
3. Replace `public/game.html` with the exported game build and push —
   Render redeploys automatically.
4. Note: free services sleep after ~15 idle minutes; the first visit
   after sleep takes ~30s to wake. Normal for free hosting.

## Co-op flow
Host taps **Host Co-op** → gets a code like `K7QX2M` → sends it to a
friend → friend opens the site, enters the code, joins the same seeded
world. The game client uses `public/signaling.js`
(`ScholarsSignal.createRoom / joinRoom / relay`).

## Run locally
```
node server.js        # http://localhost:3000
```
