@echo off
cd /d C:\Users\mdsad\Downloads\mini-raft-board\replicas\replica1
set PORT=5001
set NODE_ID=replica1
set PEER_URLS=http://localhost:5002,http://localhost:5003
node server.js

