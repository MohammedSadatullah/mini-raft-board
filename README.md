# Mini-RAFT Drawing Board

A distributed real-time drawing board built for the Mini-RAFT assignment.

## Project Goal

Build a collaborative whiteboard with:

- `frontend`: browser canvas UI
- `gateway`: WebSocket server for clients
- `replica1`, `replica2`, `replica3`: Mini-RAFT replicas
- `docker-compose.yml`: local distributed deployment on one machine

The system must support:

- leader election
- heartbeat-based failover
- log replication
- majority commit
- restarted node catch-up with `/sync-log`
- zero-downtime-ish local demo behavior during replica reload/restart

## Recommended Tech Stack

- Frontend: `HTML/CSS/JavaScript` or `React`
- Gateway: `Node.js + Express + ws`
- Replicas: `Node.js + Express`
- Containerization: `Docker + Docker Compose`

This repository starts with a service layout and design documents so implementation can be split cleanly across a team.

## Folder Structure

```text
mini-raft-board/
  docs/
    architecture.md
    api-contracts.md
    implementation-plan.md
  frontend/
  gateway/
  replicas/
    replica1/
    replica2/
    replica3/
  docker-compose.yml
```

## Implementation Order

1. Build the browser canvas and stroke format.
2. Build the gateway WebSocket server.
3. Build one replica with in-memory log and debug endpoints.
4. Run three replicas and add election + heartbeat logic.
5. Add AppendEntries replication and majority commit.
6. Make the gateway discover and reroute to the active leader.
7. Add restarted-node catch-up using `/sync-log`.
8. Add Docker, bind mounts, reload, and demo scripts.

## Demo Checklist

- Two or more clients can draw at the same time.
- One leader is elected from three replicas.
- Stopping the leader causes a new election.
- Gateway continues routing without dropping clients.
- Restarted follower catches up to committed entries.
- Replica logs show terms, votes, commits, and leader changes.

## Local Run Scripts

For Windows local testing without Docker Desktop, use:

- `start-local-replica1.bat`
- `start-local-replica2.bat`
- `start-local-replica3.bat`
- `start-local-gateway.bat`
- `start-local-frontend.bat`
