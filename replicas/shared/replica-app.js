const fs = require("fs");
const http = require("http");
const path = require("path");

const HEARTBEAT_INTERVAL_MS = Number(process.env.HEARTBEAT_INTERVAL_MS || 150);
const ELECTION_TIMEOUT_MIN_MS = Number(process.env.ELECTION_TIMEOUT_MIN_MS || 500);
const ELECTION_TIMEOUT_MAX_MS = Number(process.env.ELECTION_TIMEOUT_MAX_MS || 800);

function createReplicaServer() {
  const PORT = Number(process.env.PORT || 5001);
  const NODE_ID = process.env.NODE_ID || "replica1";
  const PEER_URLS = (process.env.PEER_URLS || "")
    .split(",")
    .map((value) => value.trim())
    .filter(Boolean);
  const stateFilePath = process.env.RAFT_STATE_FILE || path.join(process.cwd(), "raft-state.json");

  const raft = {
    nodeId: NODE_ID,
    state: "Follower",
    currentTerm: 0,
    votedFor: null,
    leaderId: null,
    log: [],
    commitIndex: 0,
    lastApplied: 0,
    knownPeers: PEER_URLS
  };

  let electionTimer = null;
  let heartbeatTimer = null;
  let peerStatusTimer = null;
  let shuttingDown = false;

  function logEvent(message) {
    console.log(`[${raft.nodeId}] ${message}`);
  }

  function saveState() {
    const persistedState = {
      currentTerm: raft.currentTerm,
      votedFor: raft.votedFor,
      leaderId: raft.leaderId,
      log: raft.log,
      commitIndex: raft.commitIndex,
      lastApplied: raft.lastApplied
    };

    fs.writeFileSync(stateFilePath, JSON.stringify(persistedState, null, 2));
  }

  function loadState() {
    if (!fs.existsSync(stateFilePath)) {
      return;
    }

    const persistedState = JSON.parse(fs.readFileSync(stateFilePath, "utf8"));
    raft.currentTerm = Number(persistedState.currentTerm || 0);
    raft.votedFor = persistedState.votedFor || null;
    raft.leaderId = persistedState.leaderId || null;
    raft.log = Array.isArray(persistedState.log) ? persistedState.log : [];
    raft.commitIndex = Math.min(Number(persistedState.commitIndex || 0), raft.log.length);
    raft.lastApplied = Math.min(Number(persistedState.lastApplied || 0), raft.commitIndex);

    for (let index = 0; index < raft.commitIndex; index += 1) {
      raft.log[index].committed = true;
    }
  }

  function sendJson(response, statusCode, payload) {
    response.writeHead(statusCode, {
      "Content-Type": "application/json; charset=utf-8"
    });
    response.end(JSON.stringify(payload));
  }

  function readJson(request) {
    return new Promise((resolve, reject) => {
      let body = "";
      request.on("data", (chunk) => {
        body += chunk.toString();
      });
      request.on("end", () => {
        try {
          resolve(body ? JSON.parse(body) : {});
        } catch (error) {
          reject(error);
        }
      });
      request.on("error", reject);
    });
  }

  function randomElectionTimeout() {
    const delta = ELECTION_TIMEOUT_MAX_MS - ELECTION_TIMEOUT_MIN_MS;
    return ELECTION_TIMEOUT_MIN_MS + Math.floor(Math.random() * (delta + 1));
  }

  function majorityCount() {
    return Math.floor((PEER_URLS.length + 1) / 2) + 1;
  }

  function getLogEntry(index) {
    if (index <= 0) {
      return null;
    }
    return raft.log[index - 1] || null;
  }

  function getLastLogInfo() {
    const lastEntry = raft.log[raft.log.length - 1];
    return {
      lastLogIndex: lastEntry ? lastEntry.index : 0,
      lastLogTerm: lastEntry ? lastEntry.term : 0
    };
  }

  function isCandidateLogUpToDate(candidateLastLogIndex, candidateLastLogTerm) {
    const { lastLogIndex, lastLogTerm } = getLastLogInfo();
    if (candidateLastLogTerm !== lastLogTerm) {
      return candidateLastLogTerm > lastLogTerm;
    }
    return candidateLastLogIndex >= lastLogIndex;
  }

  function clearHeartbeatTimer() {
    if (heartbeatTimer) {
      clearInterval(heartbeatTimer);
      heartbeatTimer = null;
    }
  }

  function clearPeerStatusTimer() {
    if (peerStatusTimer) {
      clearInterval(peerStatusTimer);
      peerStatusTimer = null;
    }
  }

  function resetElectionTimer() {
    if (shuttingDown) {
      return;
    }
    if (electionTimer) {
      clearTimeout(electionTimer);
    }
    electionTimer = setTimeout(() => {
      startElection();
    }, randomElectionTimeout());
  }

  function becomeFollower(term, leaderId = null) {
    const changed = raft.state !== "Follower" || raft.currentTerm !== term || raft.leaderId !== leaderId;
    const previousTerm = raft.currentTerm;
    raft.state = "Follower";
    raft.currentTerm = term;
    raft.leaderId = leaderId;
    if (term > previousTerm) {
      raft.votedFor = null;
    }
    clearHeartbeatTimer();
    resetElectionTimer();
    saveState();
    if (changed) {
      logEvent(`became Follower for term ${raft.currentTerm}${leaderId ? ` under ${leaderId}` : ""}`);
    }
  }

  function becomeLeader() {
    raft.state = "Leader";
    raft.leaderId = raft.nodeId;
    raft.votedFor = raft.nodeId;
    clearHeartbeatTimer();
    if (electionTimer) {
      clearTimeout(electionTimer);
      electionTimer = null;
    }
    saveState();
    logEvent(`became Leader for term ${raft.currentTerm}`);
    heartbeatTimer = setInterval(() => {
      void sendHeartbeats();
    }, HEARTBEAT_INTERVAL_MS);
    void sendHeartbeats();
  }

  async function fetchPeerStatus(peerUrl) {
    try {
      return await fetchJson(`${peerUrl}/status`);
    } catch (error) {
      return null;
    }
  }

  function comparePeerFreshness(left, right) {
    const leftCommitIndex = Number(left?.commitIndex || 0);
    const rightCommitIndex = Number(right?.commitIndex || 0);
    if (leftCommitIndex !== rightCommitIndex) {
      return leftCommitIndex - rightCommitIndex;
    }

    const leftLogLength = Number(left?.logLength || 0);
    const rightLogLength = Number(right?.logLength || 0);
    if (leftLogLength !== rightLogLength) {
      return leftLogLength - rightLogLength;
    }

    return Number(left?.currentTerm || 0) - Number(right?.currentTerm || 0);
  }

  function getLocalFreshness() {
    return {
      currentTerm: raft.currentTerm,
      commitIndex: raft.commitIndex,
      logLength: raft.log.length
    };
  }

  async function fetchPeerLog(peerUrl) {
    try {
      const payload = await fetchJson(`${peerUrl}/log`);
      return Array.isArray(payload.entries) ? payload.entries : [];
    } catch (error) {
      logEvent(`failed to fetch log from ${peerUrl}: ${formatError(error)}`);
      return null;
    }
  }

  function adoptLog(entries, sourceNodeId) {
    raft.log = entries.map((entry, index) => ({
      ...entry,
      index: index + 1,
      committed: Boolean(entry.committed)
    }));
    raft.commitIndex = raft.log.filter((entry) => entry.committed).length;
    raft.lastApplied = raft.commitIndex;
    saveState();
    logEvent(`adopted ${raft.log.length} log entr${raft.log.length === 1 ? "y" : "ies"} from ${sourceNodeId}`);
  }

  async function refreshLogFromPeers(peerStatuses = null) {
    const statuses =
      peerStatuses ||
      (await Promise.all(
        PEER_URLS.map(async (peerUrl) => {
          const status = await fetchPeerStatus(peerUrl);
          return status ? { ...status, peerUrl } : null;
        })
      ));
    const candidates = statuses.filter(Boolean);
    let freshestPeer = null;

    for (const candidate of candidates) {
      if (comparePeerFreshness(candidate, getLocalFreshness()) <= 0) {
        continue;
      }

      if (!freshestPeer || comparePeerFreshness(candidate, freshestPeer) > 0) {
        freshestPeer = candidate;
      }
    }

    if (!freshestPeer) {
      return false;
    }

    const entries = await fetchPeerLog(freshestPeer.peerUrl);
    if (!entries) {
      return false;
    }

    adoptLog(entries, freshestPeer.nodeId || freshestPeer.peerUrl);
    return true;
  }

  async function reconcileTermWithPeers() {
    const peerStatuses = await Promise.all(
      PEER_URLS.map(async (peerUrl) => {
        const status = await fetchPeerStatus(peerUrl);
        return status ? { ...status, peerUrl } : null;
      })
    );

    for (const peerStatus of peerStatuses) {
      if (!peerStatus) {
        continue;
      }

      if (peerStatus.currentTerm > raft.currentTerm) {
        const observedLeaderId =
          peerStatus.leaderId || (peerStatus.state === "Leader" ? peerStatus.nodeId : null);
        logEvent(
          `observed higher term ${peerStatus.currentTerm} from ${peerStatus.nodeId}; stepping down${observedLeaderId ? ` under ${observedLeaderId}` : ""}`
        );
        becomeFollower(peerStatus.currentTerm, observedLeaderId);
        return;
      }
    }

    await refreshLogFromPeers(peerStatuses);
  }

  async function fetchJson(url, options = {}) {
    let response;
    try {
      response = await fetch(url, options);
    } catch (error) {
      throw new Error(`Network error while requesting ${url}: ${formatError(error)}`);
    }

    const responseText = await response.text();
    if (!response.ok) {
      const detail = responseText ? ` - ${responseText}` : "";
      throw new Error(`Request to ${url} failed with status ${response.status}${detail}`);
    }

    if (!responseText) {
      return {};
    }

    try {
      return JSON.parse(responseText);
    } catch (error) {
      throw new Error(`Invalid JSON from ${url}: ${formatError(error)}`);
    }
  }

  function formatError(error) {
    if (error instanceof Error) {
      return error.message;
    }
    return String(error);
  }

  async function sendVoteRequest(peerUrl, term) {
    const { lastLogIndex, lastLogTerm } = getLastLogInfo();
    try {
      return await fetchJson(`${peerUrl}/request-vote`, {
        method: "POST",
        headers: {
          "Content-Type": "application/json"
        },
        body: JSON.stringify({
          term,
          candidateId: raft.nodeId,
          lastLogIndex,
          lastLogTerm
        })
      });
    } catch (error) {
      return null;
    }
  }

  async function startElection() {
    if (shuttingDown) {
      return;
    }

    if (raft.state === "Leader") {
      return;
    }

    raft.state = "Candidate";
    raft.currentTerm += 1;
    raft.votedFor = raft.nodeId;
    raft.leaderId = null;
    saveState();
    resetElectionTimer();
    logEvent(`started election for term ${raft.currentTerm}`);

    const electionTerm = raft.currentTerm;
    let votes = 1;
    const responses = await Promise.all(PEER_URLS.map((peerUrl) => sendVoteRequest(peerUrl, electionTerm)));

    for (const response of responses) {
      if (!response) {
        continue;
      }

      if (response.term > raft.currentTerm) {
        becomeFollower(response.term, null);
        return;
      }

      if (raft.state !== "Candidate" || raft.currentTerm !== electionTerm) {
        return;
      }

      if (response.voteGranted) {
        votes += 1;
      }
    }

    if (votes >= majorityCount() && raft.state === "Candidate" && raft.currentTerm === electionTerm) {
      await refreshLogFromPeers();
      becomeLeader();
    } else if (raft.state === "Candidate") {
      logEvent(`election for term ${electionTerm} ended with ${votes} vote(s)`);
    }
  }

  function applyCommitIndex(leaderCommit) {
    if (!leaderCommit) {
      return;
    }

    const newCommitIndex = Math.min(leaderCommit, raft.log.length);
    if (newCommitIndex > raft.commitIndex) {
      raft.commitIndex = newCommitIndex;
      for (let index = 0; index < raft.commitIndex; index += 1) {
        raft.log[index].committed = true;
      }
      raft.lastApplied = raft.commitIndex;
      saveState();
    }
  }

  async function sendHeartbeatToPeer(peerUrl) {
    try {
      const response = await fetchJson(`${peerUrl}/heartbeat`, {
        method: "POST",
        headers: {
          "Content-Type": "application/json"
        },
        body: JSON.stringify({
          term: raft.currentTerm,
          leaderId: raft.nodeId,
          leaderCommit: raft.commitIndex
        })
      });

      if (response.term > raft.currentTerm) {
        becomeFollower(response.term, response.leaderId || null);
      }
    } catch (error) {
      logEvent(`heartbeat to ${peerUrl} failed in term ${raft.currentTerm}: ${formatError(error)}`);
    }
  }

  async function sendHeartbeats() {
    if (raft.state !== "Leader") {
      return;
    }
    await Promise.all(PEER_URLS.map((peerUrl) => sendHeartbeatToPeer(peerUrl)));
  }

  async function syncFollower(peerUrl, fromIndex) {
    const entries = raft.log
      .filter((entry) => entry.index >= fromIndex && entry.index <= raft.commitIndex)
      .map((entry) => ({ ...entry, committed: true }));

    try {
      const response = await fetchJson(`${peerUrl}/sync-log`, {
        method: "POST",
        headers: {
          "Content-Type": "application/json"
        },
        body: JSON.stringify({
          term: raft.currentTerm,
          leaderId: raft.nodeId,
          fromIndex,
          entries,
          leaderCommit: raft.commitIndex
        })
      });

      if (response.term > raft.currentTerm) {
        becomeFollower(response.term, response.leaderId || null);
        return false;
      }
      return response.success;
    } catch (error) {
      logEvent(`sync-log to ${peerUrl} failed in term ${raft.currentTerm}: ${formatError(error)}`);
      return false;
    }
  }

  async function replicateEntryToPeer(peerUrl, entry) {
    try {
      const response = await fetchJson(`${peerUrl}/append-entries`, {
        method: "POST",
        headers: {
          "Content-Type": "application/json"
        },
        body: JSON.stringify({
          term: raft.currentTerm,
          leaderId: raft.nodeId,
          prevLogIndex: entry.index - 1,
          prevLogTerm: entry.index > 1 ? getLogEntry(entry.index - 1)?.term || 0 : 0,
          leaderCommit: raft.commitIndex,
          entry
        })
      });

      if (response.term > raft.currentTerm) {
        becomeFollower(response.term, response.leaderId || null);
        return false;
      }

      if (response.success) {
        return true;
      }

      if (typeof response.currentLogLength === "number") {
        return syncFollower(peerUrl, response.currentLogLength + 1);
      }

      return false;
    } catch (error) {
      logEvent(`append-entries to ${peerUrl} failed in term ${raft.currentTerm}: ${formatError(error)}`);
      return false;
    }
  }

  async function commitEntry(entry) {
    entry.committed = true;
    raft.commitIndex = entry.index;
    raft.lastApplied = entry.index;
    saveState();
    await sendHeartbeats();
    for (const peerUrl of PEER_URLS) {
      void syncFollower(peerUrl, entry.index);
    }
  }

  async function handleClientEntry(stroke) {
    if (raft.state !== "Leader") {
      return {
        statusCode: 409,
        payload: {
          accepted: false,
          leaderId: raft.leaderId,
          reason: "NOT_LEADER"
        }
      };
    }

    const entry = {
      index: raft.log.length + 1,
      term: raft.currentTerm,
      type: "stroke",
      committed: false,
      payload: stroke
    };
    raft.log.push(entry);
    saveState();

    let acknowledgements = 1;
    const results = await Promise.all(PEER_URLS.map((peerUrl) => replicateEntryToPeer(peerUrl, entry)));
    for (const success of results) {
      if (success) {
        acknowledgements += 1;
      }
    }

    if (acknowledgements >= majorityCount()) {
      await commitEntry(entry);
      logEvent(`committed stroke ${entry.index} with ${acknowledgements}/${PEER_URLS.length + 1} acknowledgements`);
      return {
        statusCode: 200,
        payload: {
          accepted: true,
          leaderId: raft.nodeId,
          term: raft.currentTerm,
          entry
        }
      };
    }

    raft.log.pop();
    saveState();
    logEvent(`failed to commit stroke ${entry.index}; only ${acknowledgements} acknowledgement(s)`);
    return {
      statusCode: 503,
      payload: {
        accepted: false,
        leaderId: raft.nodeId,
        reason: "MAJORITY_NOT_REACHED"
      }
    };
  }

  const server = http.createServer(async (request, response) => {
    try {
      if (request.method === "GET" && request.url === "/health") {
        sendJson(response, 200, { ok: true, nodeId: raft.nodeId });
        return;
      }

      if (request.method === "GET" && request.url === "/status") {
        sendJson(response, 200, {
          nodeId: raft.nodeId,
          state: raft.state,
          currentTerm: raft.currentTerm,
          leaderId: raft.leaderId,
          commitIndex: raft.commitIndex,
          logLength: raft.log.length,
          votedFor: raft.votedFor
        });
        return;
      }

      if (request.method === "GET" && request.url === "/log") {
        sendJson(response, 200, { entries: raft.log });
        return;
      }

      if (request.method === "POST" && request.url === "/client-entry") {
        const payload = await readJson(request);
        const result = await handleClientEntry(payload.stroke);
        sendJson(response, result.statusCode, result.payload);
        return;
      }

      if (request.method === "POST" && request.url === "/request-vote") {
        const payload = await readJson(request);

        if (payload.term < raft.currentTerm) {
          sendJson(response, 200, {
            term: raft.currentTerm,
            voteGranted: false,
            voterId: raft.nodeId
          });
          return;
        }

        if (payload.term > raft.currentTerm) {
          becomeFollower(payload.term, null);
        }

        const canVote = raft.votedFor === null || raft.votedFor === payload.candidateId;
        const logUpToDate = isCandidateLogUpToDate(payload.lastLogIndex || 0, payload.lastLogTerm || 0);
        const voteGranted = canVote && logUpToDate;

        if (voteGranted) {
          raft.votedFor = payload.candidateId;
          raft.leaderId = null;
          saveState();
          resetElectionTimer();
          logEvent(`voted for ${payload.candidateId} in term ${raft.currentTerm}`);
        }

        sendJson(response, 200, {
          term: raft.currentTerm,
          voteGranted,
          voterId: raft.nodeId
        });
        return;
      }

      if (request.method === "POST" && request.url === "/heartbeat") {
        const payload = await readJson(request);

        if (payload.term < raft.currentTerm) {
          sendJson(response, 200, {
            term: raft.currentTerm,
            ok: false,
            leaderId: raft.leaderId
          });
          return;
        }

        if (payload.term >= raft.currentTerm) {
          becomeFollower(payload.term, payload.leaderId);
          applyCommitIndex(payload.leaderCommit || 0);
        }

        sendJson(response, 200, {
          term: raft.currentTerm,
          ok: true,
          leaderId: raft.leaderId
        });
        return;
      }

      if (request.method === "POST" && request.url === "/append-entries") {
        const payload = await readJson(request);

        if (payload.term < raft.currentTerm) {
          sendJson(response, 200, {
            term: raft.currentTerm,
            success: false,
            currentLogLength: raft.log.length
          });
          return;
        }

        becomeFollower(payload.term, payload.leaderId);

        const expectedPrev = payload.prevLogIndex || 0;
        if (expectedPrev > raft.log.length) {
          sendJson(response, 200, {
            term: raft.currentTerm,
            success: false,
            currentLogLength: raft.log.length
          });
          return;
        }

        if (expectedPrev > 0) {
          const previousEntry = getLogEntry(expectedPrev);
          if (!previousEntry || previousEntry.term !== payload.prevLogTerm) {
            raft.log = raft.log.slice(0, Math.max(0, expectedPrev - 1));
            raft.commitIndex = Math.min(raft.commitIndex, raft.log.length);
            raft.lastApplied = Math.min(raft.lastApplied, raft.commitIndex);
            saveState();
            sendJson(response, 200, {
              term: raft.currentTerm,
              success: false,
              currentLogLength: raft.log.length
            });
            return;
          }
        }

        if (payload.entry) {
          const existingEntry = getLogEntry(payload.entry.index);
          if (!existingEntry) {
            raft.log.push({ ...payload.entry });
          } else if (existingEntry.term !== payload.entry.term) {
            raft.log = raft.log.slice(0, payload.entry.index - 1);
            raft.log.push({ ...payload.entry });
          } else {
            raft.log[payload.entry.index - 1] = {
              ...existingEntry,
              ...payload.entry
            };
          }
          saveState();
        }

        applyCommitIndex(payload.leaderCommit || 0);
        sendJson(response, 200, {
          term: raft.currentTerm,
          success: true,
          matchIndex: payload.entry ? payload.entry.index : raft.log.length
        });
        return;
      }

      if (request.method === "POST" && request.url === "/sync-log") {
        const payload = await readJson(request);

        if (payload.term < raft.currentTerm) {
          sendJson(response, 200, {
            term: raft.currentTerm,
            success: false,
            lastSyncedIndex: raft.commitIndex
          });
          return;
        }

        becomeFollower(payload.term, payload.leaderId);
        const fromIndex = Math.max(1, payload.fromIndex || 1);
        raft.log = raft.log.slice(0, fromIndex - 1).concat(payload.entries || []);
        raft.commitIndex = Math.min(raft.commitIndex, raft.log.length);
        raft.lastApplied = Math.min(raft.lastApplied, raft.commitIndex);
        saveState();
        applyCommitIndex(payload.leaderCommit || 0);

        sendJson(response, 200, {
          term: raft.currentTerm,
          success: true,
          lastSyncedIndex: raft.commitIndex
        });
        return;
      }

      sendJson(response, 404, { error: "Not found" });
    } catch (error) {
      sendJson(response, 500, {
        error: error.message
      });
    }
  });

  loadState();

  server.listen(PORT, () => {
    logEvent(`listening on http://localhost:${PORT}`);
    if (fs.existsSync(stateFilePath)) {
      logEvent(`loaded persisted state from ${stateFilePath}`);
    }
    resetElectionTimer();
    peerStatusTimer = setInterval(() => {
      void reconcileTermWithPeers();
    }, HEARTBEAT_INTERVAL_MS * 2);
    void reconcileTermWithPeers();
  });

  function shutdown(signal) {
    if (shuttingDown) {
      return;
    }

    shuttingDown = true;
    logEvent(`received ${signal}, shutting down gracefully`);

    if (electionTimer) {
      clearTimeout(electionTimer);
      electionTimer = null;
    }

    clearHeartbeatTimer();
    clearPeerStatusTimer();
    saveState();

    server.close(() => {
      process.exit(0);
    });

    setTimeout(() => process.exit(0), 3000).unref();
  }

  process.on("SIGINT", () => shutdown("SIGINT"));
  process.on("SIGTERM", () => shutdown("SIGTERM"));
}

module.exports = {
  createReplicaServer
};
