const http = require("http");
const WebSocket = require("ws");

const PORT = Number(process.env.PORT || 4000);
const REPLICA_URLS = (process.env.REPLICA_URLS || "http://replica1:5001")
  .split(",")
  .map((value) => value.trim())
  .filter(Boolean);

let leader = {
  leaderId: "unknown",
  leaderUrl: REPLICA_URLS[0] || null,
  term: 0
};

const sockets = new Set();
let leaderDiscoveryInterval = null;

function sendJson(response, statusCode, payload) {
  response.writeHead(statusCode, {
    "Content-Type": "application/json; charset=utf-8"
  });
  response.end(JSON.stringify(payload));
}

async function getReplicaStatus(replicaUrl) {
  try {
    const response = await fetch(`${replicaUrl}/status`);
    if (!response.ok) {
      return null;
    }
    const payload = await response.json();
    return { ...payload, replicaUrl };
  } catch (error) {
    return null;
  }
}

async function discoverLeader() {
  const statuses = await Promise.all(REPLICA_URLS.map((replicaUrl) => getReplicaStatus(replicaUrl)));
  const healthy = statuses.filter(Boolean);
  const leaderStatus = healthy.find((status) => status.state === "Leader");

  if (leaderStatus) {
    leader = {
      leaderId: leaderStatus.nodeId,
      leaderUrl: leaderStatus.replicaUrl,
      term: leaderStatus.currentTerm
    };
  } else if (!leader.leaderUrl && healthy[0]) {
    leader = {
      leaderId: healthy[0].nodeId,
      leaderUrl: healthy[0].replicaUrl,
      term: healthy[0].currentTerm
    };
  }

  broadcast({
    type: "cluster:leader",
    payload: {
      leaderId: leader.leaderId,
      term: leader.term
    }
  });

  return leader;
}

async function fetchCommittedStrokes() {
  await discoverLeader();

  if (!leader.leaderUrl) {
    return [];
  }

  try {
    const response = await fetch(`${leader.leaderUrl}/log`);
    if (!response.ok) {
      return [];
    }

    const payload = await response.json();
    const entries = Array.isArray(payload.entries) ? payload.entries : [];
    return entries
      .filter((entry) => entry && entry.committed && entry.type === "stroke" && entry.payload)
      .map((entry) => ({
        index: entry.index,
        stroke: entry.payload
      }));
  } catch (error) {
    return [];
  }
}

function scheduleLeaderDiscovery() {
  void discoverLeader().catch(() => {});
}

function broadcast(message) {
  const text = JSON.stringify(message);
  for (const socket of sockets) {
    if (socket.readyState === WebSocket.OPEN) {
      socket.send(text);
    }
  }
}

async function submitToLeader(stroke) {
  if (!leader.leaderUrl || leader.leaderId === "unknown") {
    await discoverLeader();
  }

  if (!leader.leaderUrl) {
    throw new Error("No replica is currently reachable.");
  }

  let payload;

  try {
    const response = await fetch(`${leader.leaderUrl}/client-entry`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json"
      },
      body: JSON.stringify({ stroke })
    });

    payload = await response.json();
  } catch (error) {
    await discoverLeader();

    if (!leader.leaderUrl) {
      throw new Error("Leader is unavailable and no replacement is reachable yet.");
    }

    const retryResponse = await fetch(`${leader.leaderUrl}/client-entry`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json"
      },
      body: JSON.stringify({ stroke })
    });

    payload = await retryResponse.json();
  }

  if (!payload.accepted && payload.reason === "NOT_LEADER") {
    await discoverLeader();
    if (!leader.leaderUrl) {
      throw new Error("Leader changed and no new leader is ready yet.");
    }

    const retryResponse = await fetch(`${leader.leaderUrl}/client-entry`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json"
      },
      body: JSON.stringify({ stroke })
    });

    return retryResponse.json();
  }

  if (!payload.accepted) {
    throw new Error(payload.reason || "Replica rejected the stroke.");
  }

  leader = {
    leaderId: payload.leaderId,
    leaderUrl: leader.leaderUrl,
    term: payload.term
  };

  return payload;
}

const server = http.createServer(async (request, response) => {
  if (request.method === "GET" && request.url === "/health") {
    sendJson(response, 200, { ok: true });
    return;
  }

  if (request.method === "GET" && request.url === "/leader") {
    await discoverLeader();
    sendJson(response, 200, leader);
    return;
  }

  sendJson(response, 404, { error: "Not found" });
});

const wsServer = new WebSocket.Server({ server });

wsServer.on("connection", async (socket) => {
  sockets.add(socket);
  socket.send(
    JSON.stringify({
      type: "cluster:leader",
      payload: {
        leaderId: leader.leaderId,
        term: leader.term
      }
    })
  );

  const snapshot = await fetchCommittedStrokes();
  socket.send(
    JSON.stringify({
      type: "board:snapshot",
      payload: {
        strokes: snapshot
      }
    })
  );

  socket.on("message", async (rawMessage) => {
    try {
      const message = JSON.parse(rawMessage.toString());

      if (message.type !== "stroke:create") {
        return;
      }

      const result = await submitToLeader(message.payload);
      broadcast({
        type: "stroke:committed",
        payload: {
          index: result.entry.index,
          stroke: result.entry.payload
        }
      });
      broadcast({
        type: "cluster:leader",
        payload: {
          leaderId: result.leaderId,
          term: result.term
        }
      });
    } catch (error) {
      socket.send(
        JSON.stringify({
          type: "gateway:error",
          payload: {
            message: error.message
          }
        })
      );
    }
  });

  socket.on("close", () => {
    sockets.delete(socket);
  });

  await discoverLeader();
});

server.listen(PORT, () => {
  console.log(`[gateway] listening on http://localhost:${PORT}`);
  scheduleLeaderDiscovery();
  leaderDiscoveryInterval = setInterval(scheduleLeaderDiscovery, 2000);
});

function shutdown(signal) {
  console.log(`[gateway] received ${signal}, shutting down gracefully`);

  if (leaderDiscoveryInterval) {
    clearInterval(leaderDiscoveryInterval);
    leaderDiscoveryInterval = null;
  }

  for (const socket of sockets) {
    try {
      socket.close(1001, "Server shutting down");
    } catch (error) {
      // Ignore close races during shutdown.
    }
  }

  wsServer.close(() => {
    server.close(() => {
      process.exit(0);
    });
  });

  setTimeout(() => process.exit(0), 3000).unref();
}

process.on("SIGINT", () => shutdown("SIGINT"));
process.on("SIGTERM", () => shutdown("SIGTERM"));
