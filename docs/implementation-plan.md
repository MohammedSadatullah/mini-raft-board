# Implementation Plan

## Phase 1: Base Setup

- create service folders
- create Node.js apps for gateway and replicas
- create a simple static frontend
- add Dockerfiles and docker-compose

## Phase 2: Frontend + Gateway

- draw on canvas
- serialize strokes
- send strokes to gateway with WebSocket
- broadcast committed strokes back to all clients

## Phase 3: Single Replica

- implement in-memory log
- implement `/status`, `/log`, `/client-entry`
- verify gateway can submit a stroke to one node

## Phase 4: Leader Election

- random election timeout between `500-800 ms`
- candidate term increment
- `/request-vote`
- `/heartbeat`
- majority vote win

## Phase 5: Replication

- `/append-entries`
- follower append acknowledgement
- majority commit on leader
- notify gateway after commit

## Phase 6: Recovery

- follower restart with empty or stale log
- mismatch detection
- `/sync-log` catch-up from leader

## Phase 7: Demo Hardening

- structured logs
- health checks
- leader discovery
- graceful shutdown
- restart and failover demo steps

## Suggested Team Split

- Member 1: frontend canvas and client event handling
- Member 2: gateway WebSocket server and leader rerouting
- Member 3: RAFT election and heartbeat logic
- Member 4: replication, sync-log recovery, and Docker integration

