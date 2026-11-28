# Lab 3 — Haystack File System: Executive Summary

## 1. Executive summary

This lab implements the Haystack idea at small scale: **a directory object
store** that maps photo IDs to metadata and **a photo object store** that keeps
the bytes, each with its **own in-memory cache**, behind a **Web front end
that acts as a reverse proxy**. A browser uploads through the front end; the
front end asks the directory for an ID, writes bytes to the photo store, and
returns a `/photo?id=...` link. A read resolves the ID through the directory,
then reverse-proxies the byte request to the store address from that record.
The first read may fall back to disk; the next one is served from the photo
cache.

Everything is Go standard library: no NGINX, Redis, MongoDB, Cassandra or
container runtime is required. The three services are separate processes with
separate listening addresses, so the same binaries run as three ports on one
device (`./run.sh`) or as two networked machines (README, "Two-machine
deployment"). The spec's tool list is explicitly "suggested, not required".

| File | Role |
| --- | --- |
| `cache/cache.go` | shared LRU cache: capacity, TTL, hits/misses, flush |
| `directory/directory.go` | metadata store, durable JSON file, cache-first lookup, HTTP API |
| `store/store.go` | photo files, content-type sidecars, cache-first reads, HTTP API |
| `proxy/proxy.go` | upload form, control-plane calls, reverse proxy, aggregated stats |
| `cmd/directory/main.go` | directory process, flags `-addr -data -cache-capacity -cache-ttl` |
| `cmd/store/main.go` | photo store process, flags `-addr -dir -cache-capacity -cache-ttl` |
| `cmd/frontend/main.go` | front-end process, flags `-addr -directory -store` |
| `run.sh` | builds and launches the three processes on one device |
| `NAMES.txt` | team roster: names and IDs |
| `README.md` | layout, commands, endpoints, one-device and two-machine deployment |
| `*_test.go` | unit and end-to-end tests for all four packages |

Verification performed in `labs/lab3`:

```
go test ./...        # PASS — cache, directory, store and proxy packages
go test -race ./...  # PASS — no races under the race detector
./run.sh             # PASS — three processes on ports 8080/8081/8082
curl -F 'photo=@photo.bin;type=image/png' http://127.0.0.1:8080/upload
curl -D - 'http://127.0.0.1:8080/photo?id=<id>' -o photo.bin
# HTTP/1.1 200 OK, X-Haystack-Cache: hit, bytes identical to the upload
curl -s http://127.0.0.1:8080/stats
# {"directory":{"cache":{"entries":1,"hits":1,"misses":0},"records":1},
#  "failures":0,"requests":2,"store":{"cache":{"entries":1,"hits":1,"misses":0}},"uploads":1}
```

## 2. Request flow and public interfaces

### Upload

1. Browser posts `multipart/form-data` with field `photo` to `POST /upload`.
2. Front end reads at most 16 MiB and determines the content type from the
   multipart part, falling back to `http.DetectContentType`.
3. Front end calls `POST /meta` on the directory with
   `{"filename":...,"contentType":...,"size":...,"store":...}`.
4. Directory generates `ph_<16 hex chars>`, appends the record to its JSON
   file, warms its cache and returns the metadata.
5. Front end posts the raw bytes to `POST /photos/<id>` on the store named in
   the record. The store writes a temp file, atomically renames it, writes a
   `.type` sidecar and warms its cache.
6. Front end returns `{"id","url","filename","size","contentType","store"}`.

If step 5 fails, the front end calls `DELETE /meta/<id>` so the directory never
keeps a reference to a photo that does not exist.

### Download

1. Browser requests `GET /photo?id=<id>` from the front end.
2. Front end calls `GET /meta/<id>`. A `404` becomes a `404` to the browser;
   any other failure becomes `502`.
3. Front end clones the request, sets the internal `X-Haystack-Target` header
   to `record.Store + "/photos/" + id`, and hands it to one shared
   `httputil.ReverseProxy`.
4. The proxy's `Director` rewrites scheme, host and path from that header and
   removes it before the request leaves the process.
5. The store checks its cache; on a miss it reads the file and sidecar, warms
   the cache, and answers with `X-Haystack-Cache: hit|miss`. The header travels
   back through the reverse proxy to the browser.

### Service interfaces

```go
directory.New(path string, capacity int, ttl time.Duration) (*Service, error)
func (s *directory.Service) Allocate(directory.AllocationRequest) (directory.Metadata, error)
func (s *directory.Service) Lookup(id string) (directory.Metadata, bool)
func (s *directory.Service) Delete(id string) error
func (s *directory.Service) Handler() http.Handler

store.New(dir string, capacity int, ttl time.Duration) (*Service, error)
func (s *store.Service) Put(id string, data []byte, contentType string) error
func (s *store.Service) Get(id string) (data []byte, contentType, status string, err error)
func (s *store.Service) Handler() http.Handler

proxy.New(directoryAddress, storeAddress string) (*Service, error)
func (s *proxy.Service) Handler() http.Handler
```

## 3. Data model and constants

| Name | Value / shape | Why |
| --- | --- | --- |
| Photo ID | `ph_` + 8 random bytes in hex | opaque, safe in paths and URLs |
| `Metadata` | id, filename, contentType, size, store, createdAt | the directory record returned to the front end |
| Directory file | indented JSON array of `Metadata` | human-inspectable durable directory |
| Photo file | raw bytes at `data/photos/<id>` | one file per object, like Haystack needles |
| Content-type file | `data/photos/<id>.type` | avoids guessing the type on disk reads |
| `maxPhotoBytes` | `16 << 20` | bounds both upload paths |
| max allocation body | `1 << 20` | bounds metadata requests |
| default ports | 8080 / 8081 / 8082 | front end / directory / store |
| default caches | 256 directory records, 64 photos, 5 min TTL | small but useful on one device |
| `idPattern` | `^[A-Za-z0-9_-]{1,64}$` | prevents path traversal through IDs |

## 4. `cache/cache.go`

`Cache` holds a `map[string]*list.Element` and a `container/list` ordered by
recency. One mutex covers both structures and the counters, so `Get`, `Put`,
`Delete`, `Flush` and `Stats` are safe under `-race`.

- `New(capacity, ttl)` rejects non-positive capacity and normalizes a negative
  TTL to `0`, which means "never expire".
- `Get` finds the element, checks `expires`, moves it to the front and counts
  a hit. An expired or absent key counts as a miss; an expired element is
  removed immediately.
- `Put` replaces an existing value and refreshes its TTL and recency;
  otherwise it pushes a new front element and evicts from the back until the
  entry count is within capacity.
- `Flush` resets the map and list but preserves the counters. It is used by
  the tests to force a disk read and is deliberately not exposed over HTTP.
- `Stats` returns cumulative hits, misses and the live entry count; both
  services publish those numbers on `/stats`.

Values are `any`: the directory caches `Metadata`, the store caches
`cachedPhoto{data, contentType}`. Sharing one implementation keeps their
eviction and measurement behavior identical.

## 5. `directory/directory.go`

`Service` keeps `metadata map[string]Metadata` under an `RWMutex` plus the
shared cache. `New` creates the data folder, loads an existing JSON array and
silently skips records with unsafe IDs, then persists an empty array when no
file exists.

- `Allocate` validates filename, size and store address, generates a random
  ID, inserts the record, persists it and warms the cache. If persistence
  fails it removes the record from memory before returning the error.
- `Lookup` checks the cache first; on a miss it takes a read lock, reads the
  map and warms the cache for the next request. This is the directory half of
  the Haystack lookup path.
- `Delete` removes a record, persists the directory and invalidates the cache
  entry. It is the cleanup path for failed uploads.
- `persistLocked` marshals all records, writes a `.directory-*.tmp` file and
  renames it over the target. Readers see either the old or the new document,
  never a partial one. The caller holds the write lock.
- `Handler` routes `POST /meta`, `GET|DELETE /meta/{id}`, `GET /stats` and
  `GET /health`. Method checks use `r.Method` rather than Go 1.22 mux method
  patterns so the module stays compatible with its `go 1.20` directive.

Tests cover reload from disk, cache hit after disk read, rejected input, the
full HTTP flow, TTL expiry and 40 concurrent allocations.

## 6. `store/store.go`

`Service` owns a folder and a cache; file names are derived with
`filepath.Base` after ID validation, so `../` and slashes cannot escape.

- `Put` writes the bytes to `.photo-*.tmp`, closes and renames to `<id>`,
  writes the `.type` sidecar, and caches a **copy** of the caller's slice.
  Copying prevents a reused upload buffer from corrupting the cache.
- `Get` returns `(data, contentType, "hit", nil)` from cache, or reads both
  files on a miss, warms the cache and returns `"miss"`. Missing files map to
  the `ErrNotFound` sentinel; other I/O errors are wrapped with `%w`.
- `Handler` serves `POST|GET /photos/{id}`, `GET /stats` and `GET /health`.
  Uploads are limited with `io.LimitReader(maxPhotoBytes+1)`; downloads set
  `X-Haystack-Cache`, `X-Haystack-Photo-ID`, `Content-Type` and
  `Content-Length`.
- Content types are stripped of `\r` and `\n` before being used as headers.

Tests cover cache warmth, disk fallback after a fresh start, LRU eviction,
TTL expiry, invalid IDs, a 16 MiB+1 upload rejection, the HTTP flow and 20
concurrent uploads.

## 7. `proxy/proxy.go`

`Service` holds normalized directory and store base URLs, an `http.Client`
with a 15 s timeout for control-plane calls, and one `httputil.ReverseProxy`
for byte-plane calls. `New` rejects relative addresses and non-http schemes.

- `handler` routes `/`, `/upload`, `/photo`, `/stats` and `/health`. Only
  `/upload` and `/photo` increment the request counter; `/upload` also
  increments uploads.
- `handleUpload` enforces the multipart and size limits, resolves a record
  through the directory, pushes bytes to the store, and returns the reference.
  Any downstream error becomes `502`, and a store failure deletes the freshly
  allocated record.
- `handlePhoto` validates the ID, resolves the record, clones the request and
  sets `X-Haystack-Target` to the store URL from the record. The `Director`
  applies that target and drops the header; the shared `ErrorHandler` counts a
  failure and replies `502` if the store is unreachable.
- `handleStats` fetches both downstream `/stats` documents and combines them
  with the front-end counters, which makes the cache behavior visible in one
  request.
- The root page is a small HTML form using `fetch('/upload', ...)`; it renders
  the returned `/photo?id=...` link.

Tests run a real directory service, a real photo store and the front end as
`httptest` servers: upload → read → flush both caches → cold read → warm read,
missing and invalid IDs, aggregated stats, and a dead-store upload that must
leave no directory record.

## 8. Commands and deployment

```sh
cd lab3
go test ./...
go test -race ./...
go run ./cmd/directory -addr 127.0.0.1:8081 -data data/directory.json
go run ./cmd/store -addr 127.0.0.1:8082 -dir data/photos
go run ./cmd/frontend -addr 127.0.0.1:8080 -directory http://127.0.0.1:8081 -store http://127.0.0.1:8082
./run.sh   # does the three builds and three launches above on one device
```

For two machines, bind with `-addr 0.0.0.0:...` and point the front end's
`-store` at Computer B's real address. The store records the address it was
reached at, so the reference the directory returns leads to Computer B.

## 9. Design insights, trade-offs and greatest challenges

**Design insights**

- The directory and photo store solve different problems: one returns a small
  record, the other streams bytes. They should not share a process, a cache or
  a failure domain.
- A reverse proxy is the natural front end here because the browser keeps one
  address while the byte path may point at another host.
- Cache hits need to be observable. `X-Haystack-Cache` on each photo response
  and cache counters on `/stats` make the design demonstrable without logs.
- Atomic rename for the JSON directory and the photo files makes restarts safe
  even if a write is interrupted.
- Deleting a directory record after a failed upload keeps the two stores
  consistent without a distributed transaction.

**Considerations and trade-offs**

| Decision | Chosen | Trade-off |
| --- | --- | --- |
| Building blocks | Go stdlib only | no NGINX/Redis/Cassandra dashboards, but zero installs and one test command |
| Directory durability | JSON file with atomic rename | simple and inspectable; not suited to very large directories or multi-writer access |
| Cache policy | bounded LRU + TTL, entry count | predictable and testable; byte-size-aware eviction would use memory more precisely |
| Photo metadata | raw file + `.type` sidecar | easy to inspect; two files per photo |
| Front end | `httputil.ReverseProxy` | streaming byte path through one component; control-plane calls add one extra HTTP hop |
| Consistency on failed upload | delete the new record | no orphan reference; a successful upload followed by a crash can still leave an unreferenced file |
| One-device demo | three processes, three ports | genuine HTTP boundaries on one host; the two-machine run is a flag change, not a code change |

**Greatest challenges**

1. Keeping the directory and photo store consistent when the store is
   unreachable — solved by deleting the freshly allocated record on upload
   failure and by testing exactly that path.
2. Making the cold path observable — solved with `Flush` on both caches plus
   `X-Haystack-Cache`, so a test can prove the file fallback happened.
3. Building a single reverse proxy that can target any store address — solved
   by carrying the resolved target in an internal request header and rewriting
   the URL in the `Director`.
4. Avoiding path traversal with caller-supplied IDs — solved by one strict ID
   pattern used by all three services and `filepath.Base` at the file layer.
5. Package-level concurrency — solved by short critical sections, copied byte
   slices, atomic renames and a suite that passes `go test -race ./...`.

## 10. Invariants

| Invariant | Enforced by |
| --- | --- |
| Every `/photo?id=` request resolves through the directory first | `proxy.handlePhoto` → `fetchRecord` |
| The byte path never goes through the front end's own disk | `httputil.ReverseProxy` to `record.Store` |
| Only valid IDs reach the file system | `idPattern` in directory, store and proxy |
| A cache miss still returns the correct bytes | store `Get` disk fallback with sidecar |
| Readers never see a partially written directory or photo | temp file + `os.Rename` |
| A failed store upload leaves no dangling directory reference | `proxy.handleUpload` → `deleteRecord` |
| Cache counters match observed hits and misses | `cache.Stats` published by both services |
| The lab runs on one device and moves to two with flags only | `-addr`, `-directory`, `-store` |
