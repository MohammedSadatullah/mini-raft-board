@echo off
cd /d C:\Users\mdsad\Downloads\mini-raft-board\gateway
set PORT=4000
set REPLICA_URLS=http://localhost:5001,http://localhost:5002,http://localhost:5003
node server.js

