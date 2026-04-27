@echo off
cd /d C:\Users\mdsad\Downloads\mini-raft-board\replicas\replica2
set PORT=5002
set NODE_ID=replica2
set PEER_URLS=http://localhost:5001,http://localhost:5003
node server.js

