# Gateway

This service will:

- accept WebSocket clients
- receive client strokes
- forward strokes to the active leader replica
- broadcast committed strokes back to clients
- detect and track leader changes

