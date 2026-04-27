# Architecture

## Services

### 1. Frontend

Responsibilities:

- render the drawing canvas
- capture mouse and touch input
- convert movement into stroke events
- send stroke events to the gateway over WebSocket
- apply committed stroke events received from the gateway

Suggested local port:

- `frontend: 3000`

### 2. Gateway

Responsibilities:

- accept WebSocket client connections
- maintain a list of connected clients
- accept `stroke:create` events from clients
- forward client strokes to the current leader replica
- listen for committed strokes and broadcast them to all clients
- detect leader failure and reroute to the new leader

Suggested local port:

- `gateway: 4000`

### 3. Replica Cluster

Three replica services participate in Mini-RAFT:

- `replica1: 5001`
- `replica2: 5002`
- `replica3: 5003`

Each replica stores:

- `nodeId`
- `state`: `Follower | Candidate | Leader`
- `currentTerm`
- `votedFor`
- `leaderId`
- `log[]`
- `commitIndex`
- `lastApplied`
- election timeout timer
- heartbeat timer

## Request Flow

### Normal Stroke Commit

1. User draws on the frontend canvas.
2. Frontend sends `stroke:create` to the gateway over WebSocket.
3. Gateway forwards the stroke to the leader replica.
4. Leader appends the stroke to its local log as an uncommitted entry.
5. Leader sends `AppendEntries` to the two followers.
6. Followers append the entry and acknowledge the leader.
7. Once a majority acknowledges the entry, the leader marks it committed.
8. Gateway is notified about the committed stroke.
9. Gateway broadcasts the committed stroke to all connected clients.
10. All clients render the same stroke in the same order.

## Failover Flow

1. Followers expect heartbeats from the leader every `150 ms`.
2. If a follower misses heartbeats for a random `500-800 ms`, it becomes a candidate.
3. Candidate increments its term and requests votes from peers.
4. If the candidate gets `2/3` votes, it becomes the new leader.
5. Gateway detects the leader change and starts forwarding new strokes to the new leader.

## Recovery Flow

1. A restarted replica rejoins as a follower.
2. Its log may be empty or behind the cluster.
3. On mismatch, the leader uses `/sync-log` to send missing committed entries.
4. The follower appends the missing entries and updates `commitIndex`.
5. The follower re-enters normal replication flow.

## Simplifying Assumptions

To keep this assignment manageable, we should intentionally keep these choices simple:

- all logs are stored in memory for the first version
- replicas communicate over HTTP with JSON payloads
- no persistent disk recovery in version 1
- no membership changes in version 1
- only committed strokes are broadcast to clients

## Minimum Internal Modules

Each replica should eventually have:

- `server`: Express app and routes
- `raftState`: current role, term, leader, vote state
- `election`: timeout and vote logic
- `replication`: append entries and commit tracking
- `sync`: follower catch-up
- `store`: stroke log and commit index

