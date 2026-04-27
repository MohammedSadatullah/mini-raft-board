const PORT = process.env.PORT || 5001;

const peers = process.env.PEERS
  ? process.env.PEERS.split(',')
  : [];

const NODE_ID = process.env.NODE_ID || "node";
const { createReplicaServer } = require("../shared/replica-app");

createReplicaServer();
