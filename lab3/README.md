# Lab 3 — Haystack File System (Go)

A Haystack-style photo object store built with the Go standard library: a
metadata directory and a photo store, each with its own in-memory LRU cache,
behind a browser-facing reverse proxy. Uploads allocate a reference in the
directory and write bytes to the store; downloads resolve the reference and
reverse-proxy the byte request, so a second read is served from cache without
touching the image file.

## Layout

- `cache/cache.go` — the shared bounded LRU cache with TTL expiry, hit/miss
  counters and a flush helper; used by both object stores.
- `cache/cache_test.go` — eviction, expiry, counters, flush and concurrency tests.
- `directory/directory.go` — metadata object store: ID allocation, JSON-file
  persistence, cache-first lookup, and HTTP handlers.
- `directory/directory_test.go` — allocation, reload, HTTP flow, cache behavior
  and concurrent-allocation tests.
- `store/store.go` — photo object store: atomic local file writes, content-type
  sidecars, cache-first reads and HTTP handlers.
- `store/store_test.go` — disk fallback, LRU eviction, TTL, upload limits, HTTP
  flow and concurrent-upload tests.
- `proxy/proxy.go` — browser front end: upload form, directory lookup,
  `httputil.ReverseProxy` byte forwarding, aggregated stats.
- `proxy/proxy_test.go` — end-to-end upload/download, cold and warm cache
  reads, failure cleanup and stats tests.
- `cmd/directory/main.go`, `cmd/store/main.go`, `cmd/frontend/main.go` — the
  three separately addressable services.
- `run.sh` — builds and starts all three as separate processes on this device.
- `NAMES.txt` — team roster (names and IDs).
- `EXECUTIVE_SUMMARY.md` — full explanation of the design, trade-offs and
  challenges.

## Run

```sh
cd lab3
go test ./...          # all tests
go test -race ./...    # race detector
./run.sh               # three processes, one device, ports 8080/8081/8082
```

`run.sh` prints the front-end URL and stops all three processes on Ctrl-C.
Logs and runtime files are written under `data/`.

Example upload and read on one device:

```sh
curl -F 'photo=@cat.png;type=image/png' http://127.0.0.1:8080/upload
# {"contentType":"image/png","filename":"cat.png","id":"ph_131ecb51c5db96eb",
#  "size":16,"store":"http://127.0.0.1:8082","url":"/photo?id=ph_131ecb51c5db96eb"}

curl -D - 'http://127.0.0.1:8080/photo?id=ph_131ecb51c5db96eb' -o cat.png
# HTTP/1.1 200 OK
# X-Haystack-Cache: hit

curl -s http://127.0.0.1:8080/stats
# {"directory":{"cache":{"entries":1,"hits":1,"misses":0},"records":1},
#  "failures":0,"requests":2,"store":{"cache":{"entries":1,"hits":1,"misses":0}},"uploads":1}
```

## One-device deployment

Three OS processes, three ports — front end `127.0.0.1:8080`, directory
`127.0.0.1:8081`, photo store `127.0.0.1:8082`. They communicate only over
HTTP, so this is the same architecture as the two-machine version with shorter
addresses. `./run.sh` performs exactly this deployment.

## Two-machine deployment

The addresses are flags, so no code changes are needed. Suppose Computer A is
`192.168.1.10` and Computer B is `192.168.1.11`:

Computer A (proxy + request handling + directory + directory cache):

```sh
go run ./cmd/directory -addr 0.0.0.0:8081 -data data/directory.json
go run ./cmd/frontend -addr 0.0.0.0:8080 -directory http://127.0.0.1:8081 -store http://192.168.1.11:8082
```

Computer B (photo store + local image files + photo cache):

```sh
go run ./cmd/store -addr 0.0.0.0:8082 -dir data/photos
```

Open `http://192.168.1.10:8080/` in a browser on either machine. The directory
records the store address returned to the front end, so a photo reference
always points at Computer B. Allow ports 8080–8082 through the hosts' firewalls.

## HTTP API

| Service | Method and path | Purpose |
| --- | --- | --- |
| Front end | `GET /` | upload form |
| Front end | `POST /upload` | multipart field `photo`; allocate then store |
| Front end | `GET /photo?id=<id>` | resolve metadata, proxy bytes, expose `X-Haystack-Cache` |
| Front end | `GET /stats` | front-end, directory and photo-store counters |
| Directory | `POST /meta` | allocate a record from `filename`, `contentType`, `size`, `store` |
| Directory | `GET /meta/<id>` | resolve a record (cache first, JSON file second) |
| Directory | `DELETE /meta/<id>` | remove a record after a failed upload |
| Photo store | `POST /photos/<id>` | store the request body as an image file |
| Photo store | `GET /photos/<id>` | return bytes with `X-Haystack-Cache: hit\|miss` |
| Both services | `GET /stats`, `GET /health` | counters and liveness |

## Design notes

- No external services: the suggested NGINX/Redis/Cassandra stack needs
  installs and containers; the same architecture in Go stdlib runs with one
  `go test` and one `./run.sh`.
- Two independent caches: directory records and photo bytes have different
  shapes and lifetimes, so each service owns its own LRU + TTL cache.
- The directory is small and durable as JSON; atomically renamed temp files
  keep readers from seeing partial writes.
- The front end never reads image bytes itself. It uses `httputil.ReverseProxy`
  toward the address in the directory record, which is what makes a remote
  photo store transparent.
- Uploads are limited to 16 MiB, photo IDs are restricted to
  `[A-Za-z0-9_-]{1,64}`, and a failed store upload removes its directory record.
- Trade-offs, invariants and the greatest challenges are documented in
  `EXECUTIVE_SUMMARY.md`.
