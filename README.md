# CirCum Video Relay

Low-latency Docker MTProto HTTP Range streaming relay for CirCum.

- Contains **zero secrets** — all Telegram credentials and the video catalog are injected via encrypted environment variables.
- `GET /health` — liveness and RAM cache metrics.
- `GET|HEAD /video/{rid}` — protected by `X-CirCum-Relay` header matching `VIDEO_RELAY_KEY`.
