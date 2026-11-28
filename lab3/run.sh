#!/usr/bin/env bash
# One-device demonstration: three separate OS processes, three ports, one
# front end. Each process can be replaced by the same binary on another host.
set -euo pipefail

cd "$(dirname "$0")"
mkdir -p data/bin data/photos

go build -o data/bin/directory ./cmd/directory
go build -o data/bin/store ./cmd/store
go build -o data/bin/frontend ./cmd/frontend

data/bin/directory -addr 127.0.0.1:8081 -data data/directory.json >data/directory.log 2>&1 &
directory_pid=$!
data/bin/store -addr 127.0.0.1:8082 -dir data/photos >data/store.log 2>&1 &
store_pid=$!

# The directory file may be read before the first request; a short wait keeps
# the startup logs from racing the front-end announcement.
sleep 0.2
data/bin/frontend -addr 127.0.0.1:8080 -directory http://127.0.0.1:8081 -store http://127.0.0.1:8082 >data/frontend.log 2>&1 &
frontend_pid=$!

cleanup() {
	kill "$frontend_pid" "$directory_pid" "$store_pid" 2>/dev/null || true
	wait "$frontend_pid" "$directory_pid" "$store_pid" 2>/dev/null || true
}
trap cleanup EXIT INT TERM

echo "Haystack File System is running on this device:"
echo "  front end:  http://127.0.0.1:8080/"
echo "  directory:  http://127.0.0.1:8081/stats"
echo "  photo store: http://127.0.0.1:8082/stats"
echo "  combined:   http://127.0.0.1:8080/stats"
echo "Ctrl-C stops all three processes."

wait "$frontend_pid"
