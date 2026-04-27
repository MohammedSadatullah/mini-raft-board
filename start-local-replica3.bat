@echo off
cd /d C:\Users\mdsad\Downloads\mini-raft-board\replicas\replica3
set PORT=5003
set NODE_ID=replica3
set PEER_URLS=http://localhost:5001,http://localhost:5002
node server.js

