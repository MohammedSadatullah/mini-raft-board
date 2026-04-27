# API Contracts

These contracts are intentionally simple and JSON-based.

## Stroke Model

```json
{
  "id": "stroke-uuid",
  "clientId": "client-uuid",
  "color": "#111111",
  "width": 4,
  "points": [
    { "x": 120, "y": 64 },
    { "x": 124, "y": 67 }
  ],
  "timestamp": 1775432100000
}
```

## Log Entry Model

```json
{
  "index": 1,
  "term": 2,
  "type": "stroke",
  "committed": false,
  "payload": {
    "id": "stroke-uuid"
  }
}
```

## Gateway Endpoints

### `GET /health`

Returns gateway liveness.

### `GET /leader`

Returns the leader known to the gateway.

Example:

```json
{
  "leaderId": "replica2",
  "leaderUrl": "http://replica2:5002"
}
```

## Gateway WebSocket Events

### Client -> Gateway

#### `stroke:create`

```json
{
  "type": "stroke:create",
  "payload": {
    "id": "stroke-uuid",
    "clientId": "client-uuid",
    "color": "#111111",
    "width": 4,
    "points": [
      { "x": 120, "y": 64 },
      { "x": 124, "y": 67 }
    ],
    "timestamp": 1775432100000
  }
}
```

### Gateway -> Client

#### `stroke:committed`

```json
{
  "type": "stroke:committed",
  "payload": {
    "index": 14,
    "stroke": {
      "id": "stroke-uuid"
    }
  }
}
```

#### `cluster:leader`

```json
{
  "type": "cluster:leader",
  "payload": {
    "leaderId": "replica2",
    "term": 3
  }
}
```

## Replica Debug Endpoints

### `GET /health`

```json
{
  "ok": true,
  "nodeId": "replica1"
}
```

### `GET /status`

```json
{
  "nodeId": "replica1",
  "state": "Follower",
  "currentTerm": 2,
  "leaderId": "replica2",
  "commitIndex": 12,
  "logLength": 12
}
```

### `GET /log`

Returns the local log for debugging.

## Gateway -> Leader Endpoint

### `POST /client-entry`

Used by the gateway to submit a new stroke to the current leader.

```json
{
  "stroke": {
    "id": "stroke-uuid"
  }
}
```

Response:

```json
{
  "accepted": true,
  "leaderId": "replica2",
  "term": 3
}
```

If the node is not leader:

```json
{
  "accepted": false,
  "leaderId": "replica3",
  "reason": "NOT_LEADER"
}
```

## Replica RPC Endpoints

### `POST /request-vote`

Request:

```json
{
  "term": 3,
  "candidateId": "replica2"
}
```

Response:

```json
{
  "term": 3,
  "voteGranted": true,
  "voterId": "replica1"
}
```

### `POST /heartbeat`

Request:

```json
{
  "term": 3,
  "leaderId": "replica2"
}
```

Response:

```json
{
  "term": 3,
  "ok": true
}
```

### `POST /append-entries`

Request:

```json
{
  "term": 3,
  "leaderId": "replica2",
  "prevLogIndex": 11,
  "leaderCommit": 11,
  "entry": {
    "index": 12,
    "term": 3,
    "type": "stroke",
    "payload": {
      "id": "stroke-uuid"
    }
  }
}
```

Response:

```json
{
  "term": 3,
  "success": true,
  "matchIndex": 12
}
```

### `POST /sync-log`

Request:

```json
{
  "term": 3,
  "leaderId": "replica2",
  "fromIndex": 7,
  "entries": [
    {
      "index": 8,
      "term": 2,
      "type": "stroke",
      "payload": {
        "id": "stroke-8"
      }
    }
  ],
  "leaderCommit": 12
}
```

Response:

```json
{
  "term": 3,
  "success": true,
  "lastSyncedIndex": 12
}
```

