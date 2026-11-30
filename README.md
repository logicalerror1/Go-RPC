# Haystack File System

## 1. About the Project

The **Haystack File System** is a distributed photo object store inspired by Facebook's **Haystack** paper (*"Finding a needle in Haystack: Facebook's photo storage"*).

### The Problem Haystack Solves
In traditional POSIX filesystems (like ext4 or NTFS), storing millions or billions of small image files individually creates severe performance bottlenecks:
- Every file requires its own directory entry and inode metadata on disk.
- Reading a single photo often requires multiple disk seeks (directory lookup → inode lookup → file data).
- Filesystem metadata caches run out of RAM quickly when there are too many small files.

### How Our Implementation Solves It
Our system separates **metadata management** from **raw object storage** and puts an **in-memory Redis cache** in front of both:

1. **NGINX Web Proxy (`:8080`)**
   - Acts as the single front-end entry point for browser and client requests.
   - Serves the static test UI (`web/index.html`) and reverse-proxies API/photo requests (`/upload`, `/photos/`, `/health`) to the Go Directory service.

2. **Go Directory Service (`:8081`) + MySQL (`:3306`) + Redis (`:6379`)**
   - Acts as the logical-to-physical index.
   - Stores persistent volume and photo metadata (`photo_id`, `volume_id`, `offset`, `size`, `content_type`, `is_deleted`) in **MySQL**.
   - Caches hot metadata in **Redis** under `dir:{photo_id}` so reads avoid hitting MySQL.
   - Routes uploads to writable Photo Store nodes and fetches/deletes photos from the appropriate Store node.

3. **Go Photo Store Service (`:8082`) + Append-Only Volumes + Redis (`:6379`)**
   - Stores raw image bytes inside large append-only binary volume files (`data/volume_<id>.dat`) instead of individual files on disk.
   - Packs each photo into a binary **needle** containing a header (`Magic`, `Flags`, `Size`, `CRC32`) followed by the image payload.
   - Reads any photo in a single `Seek(offset)` + `Read(size)` operation and verifies data integrity with `CRC32`.
   - Caches hot photo bytes in **Redis** under `photo:{photo_id}` so repeated reads are served directly from memory.

---

## 2. Architecture & Request Flows

```text
Browser / Client
       │
       ▼  (Port 8080)
┌─────────────────────────────────────────┐
│ NGINX Reverse Proxy                     │
│  - /          -> web/index.html         │
│  - /upload    -> Directory (:8081)      │
│  - /photos/   -> Directory (:8081)      │
└──────────────────┬──────────────────────┘
                   │
                   ▼  (Port 8081)
┌─────────────────────────────────────────┐
│ Go Directory Service (Computer A)       │
│  - MySQL (:3306) : volumes & photos     │
│  - Redis (:6379) : dir:{photo_id} cache │
└──────────────────┬──────────────────────┘
                   │  HTTP (/store/write, /store/read, /store/delete)
                   ▼  (Port 8082)
┌─────────────────────────────────────────┐
│ Go Photo Store Service (Computer B)     │
│  - Disk  : data/volume_*.dat (needles)  │
│  - Redis (:6379) : photo:{photo_id}     │
└─────────────────────────────────────────┘
```

### Upload Flow (`POST /upload`)
1. Client uploads an image to **NGINX (`:8080`)**, which forwards it to the **Directory Service (`:8081`)**.
2. Directory queries **MySQL** (`GetWritableVolume`) for an active writable volume and its `store_node_url`.
3. Directory sends the raw image bytes via `POST {store_node_url}/store/write?volume_id={id}` to the **Photo Store (`:8082`)**.
4. Photo Store appends a binary needle to `data/volume_{id}.dat`, calls `fsync`, and returns `{volume_id, offset, size}`.
5. Directory generates a unique 32-character hex `photo_id`, saves the metadata in **MySQL**, caches it in **Redis** (`dir:{photo_id}`), and returns `{photo_id, url}` (`201 Created`).

### Read Flow (`GET /photos/{id}`)
1. Client requests `/photos/{id}` through **NGINX**.
2. **Directory Cache Lookup**: Directory checks **Redis** for `dir:{photo_id}`.
   - Cache hit → `X-Dir-Cache: HIT`.
   - Cache miss → queries **MySQL**, populates Redis, sets `X-Dir-Cache: MISS`.
3. **Photo Store Fetch**: Directory requests `GET {store_node_url}/store/read?volume_id=...&offset=...&photo_id=...`.
   - Photo Store checks **Redis** for `photo:{photo_id}` (`X-Store-Cache: HIT`).
   - On miss → seeks directly to `offset` in `data/volume_{id}.dat`, validates the `"HSTK"` magic bytes, deleted flag, and `CRC32` checksum, caches the bytes in Redis, and returns `X-Store-Cache: MISS`.
4. Directory streams the image bytes back with the original `Content-Type`.

### Delete Flow (`DELETE /photos/{id}`)
1. Directory looks up the photo metadata and calls `DELETE {store_node_url}/store/delete?...`.
2. Photo Store overwrites the needle's `Flags` byte in `volume_{id}.dat` to `1` (deleted) and evicts `photo:{photo_id}` from Redis.
3. Directory sets `is_deleted = TRUE` in **MySQL** and evicts `dir:{photo_id}` from Redis (`204 No Content`).

---

## 3. Project Structure & File Details

```text
haystack/
├── cmd/
│   ├── directory/
│   │   └── main.go           # Directory service entrypoint (:8081)
│   └── store/
│       └── main.go           # Photo Store service entrypoint (:8082)
├── internal/
│   ├── cache/
│   │   └── redis.go          # Shared Redis client initialization & health ping
│   ├── config/
│   │   └── config.go         # Loads ports, MySQL DSN, Redis address, data dir, TTL
│   ├── directory/
│   │   ├── handler.go        # HTTP handlers for /upload, /photos/{id}, /health
│   │   ├── repo.go           # MySQL queries for volumes & photos tables
│   │   └── service.go        # Core Directory logic, dir: Redis cache, Store HTTP client
│   └── store/
│       ├── handler.go        # HTTP handlers for /store/write, /store/read, /store/delete
│       └── volume.go         # Thread-safe append-only binary volume & needle manager
├── nginx/
│   └── haystack.conf         # NGINX reverse proxy server block (:8080)
├── sql/
│   └── schema.sql            # MySQL schema (haystack DB, volumes & photos tables)
├── web/
│   └── index.html            # Browser test UI for Upload, Load (cache status), Delete
├── go.mod                    # Go module definition & dependencies
├── go.sum                    # Dependency checksums
└── README.md                 # Project documentation
```

### What Every File Does

| File | Purpose |
| :--- | :--- |
| `cmd/directory/main.go` | Entrypoint for the **Directory Service**. Loads config, connects to MySQL and Redis, wires `Repo` → `Service` → `Handler`, and starts the HTTP server on `:8081`. |
| `cmd/store/main.go` | Entrypoint for the **Photo Store Service**. Loads config, connects to Redis, initializes `VolumeManager` for `DATA_DIR`, and starts the HTTP server on `:8082`. |
| `internal/config/config.go` | Reads environment variables (`DIR_PORT`, `STORE_PORT`, `MYSQL_DSN`, `REDIS_ADDR`, `DATA_DIR`, `CACHE_TTL`) with Laragon-ready defaults. |
| `internal/cache/redis.go` | Creates a `go-redis/v9` client with timeouts and verifies connectivity using `Ping`. |
| `internal/directory/repo.go` | Data access layer for **MySQL**: `GetWritableVolume`, `SavePhoto` (transactional insert + volume size update), `GetPhoto` (joins `photos` and `volumes`), and `MarkDeleted`. |
| `internal/directory/service.go` | Coordinates uploads, reads, and deletes across MySQL, Redis (`dir:{photo_id}`), and HTTP calls to the remote/local Photo Store node. |
| `internal/directory/handler.go` | Exposes client HTTP endpoints (`POST /upload`, `GET /photos/{id}`, `DELETE /photos/{id}`, `GET /health`), handles multipart/raw uploads, and sets `X-Dir-Cache` / `X-Store-Cache` headers. |
| `internal/store/volume.go` | Manages append-only `data/volume_<id>.dat` files with per-volume `sync.RWMutex` locks. Handles binary needle serialization (`Write`), offset seeking + CRC32 verification (`Read`), and in-place soft deletion (`Delete`). |
| `internal/store/handler.go` | Exposes internal Store HTTP endpoints (`POST /store/write`, `GET /store/read`, `DELETE /store/delete`, `GET /health`) and manages the `photo:{photo_id}` Redis cache. |
| `nginx/haystack.conf` | NGINX reverse proxy configuration on port `8080` (`server_name haystack.test`), serving `web/index.html` and forwarding `/upload`, `/photos/`, and `/health` to `:8081` (32 MB max upload size). |
| `sql/schema.sql` | Creates the `haystack` database, `volumes` and `photos` tables, and seeds default writable `volume_id = 1` pointing to `http://127.0.0.1:8082`. |
| `web/index.html` | Lightweight web UI to upload an image, inspect `X-Dir-Cache` / `X-Store-Cache` headers on load, preview the image, and delete it. |
| `go.mod` / `go.sum` | Declares Go module `haystack` and driver dependencies (`go-sql-driver/mysql` to talk to your local MySQL, `go-redis/v9` to talk to your local Redis). |

---

## 4. How to Run the Server

1. **Start Laragon**
   - Make sure **NGINX** (`:8080`), **MySQL** (`:3306`), and **Redis** (`:6379`) are running.

2. **Start the Photo Store Service** (Terminal 1):
   ```powershell
   cd e:\laragon\www\haystack
   go run ./cmd/store
   ```

3. **Start the Directory Service** (Terminal 2):
   ```powershell
   cd e:\laragon\www\haystack
   go run ./cmd/directory
   ```

4. **Open in Browser**
   - Go to **`http://haystack.test:8080`** to upload, load (watch `X-Dir-Cache` and `X-Store-Cache` switch from `MISS` to `HIT`), and delete photos.

---

## 5. Distributed Deployment (2 Computers)

### Option A: Virtual Machine (Bridged / Host-Only Network)
1. Set the VM network adapter to **Bridged** (or **Host-Only**) and note its IP (e.g., `192.168.1.50`).
2. **On Computer B (VM)**:
   - Install **Go** and **Redis** (running on `127.0.0.1:6379`).
   - Copy the `haystack` folder, allow TCP port `8082` in the firewall, and run:
     ```bash
     go run ./cmd/store
     ```
3. **On Computer A (Laptop)**:
   - Update MySQL so volume `1` points to Computer B:
     ```sql
     UPDATE haystack.volumes
     SET store_node_url = 'http://<VM-IP>:8082'
     WHERE volume_id = 1;
     ```
   - Keep NGINX, MySQL, Redis, and `go run ./cmd/directory` running on Computer A.

### Option B: Remote / Faraway Machine
1. Connect both machines using **Tailscale** / **ZeroTier** (recommended) or open/forward TCP port `8082` on Computer B.
2. Run `go run ./cmd/store` + Redis on Computer B.
3. Update `volumes.store_node_url` in Computer A's MySQL to `http://<Computer-B-IP>:8082`.

---

## 6. Technical Reference

### Binary Needle Layout (`data/volume_<id>.dat`)
| Field | Size | Type | Description |
| :--- | :--- | :--- | :--- |
| `Magic` | 4 bytes | ASCII (`"HSTK"`) | Identifies a valid needle header |
| `Flags` | 1 byte | `0` = active, `1` = deleted | Soft-delete flag updated in-place |
| `Size` | 8 bytes | `uint64` (Big Endian) | Payload length in bytes |
| `CRC32` | 4 bytes | `uint32` (Big Endian) | IEEE CRC32 checksum of the payload |
| `Data` | `Size` bytes | Raw bytes | Uploaded image bytes |

### HTTP Endpoints
- **Client (via NGINX `:8080` → Directory `:8081`)**
  - `POST /upload` — accepts `multipart/form-data` (`file`) or raw body; returns `201 Created` with `{"photo_id": "...", "url": "/photos/..."}`.
  - `GET /photos/{id}` — returns image bytes with `Content-Type`, `X-Dir-Cache: HIT|MISS`, `X-Store-Cache: HIT|MISS`.
  - `DELETE /photos/{id}` — deletes photo and returns `204 No Content`.
  - `GET /health` — returns `200 OK` (`directory ok`).
- **Internal Photo Store (`:8082`)**
  - `POST /store/write?volume_id={id}` — appends needle and returns `{"volume_id", "offset", "size"}`.
  - `GET /store/read?volume_id={id}&offset={off}&photo_id={pid}` — reads from Redis or volume file and returns `X-Cache: HIT|MISS`.
  - `DELETE /store/delete?volume_id={id}&offset={off}&photo_id={pid}` — marks needle deleted and evicts Redis key.
  - `GET /health` — returns `200 OK` (`store ok`).

### Environment Variables
| Variable | Default | Description |
| :--- | :--- | :--- |
| `DIR_PORT` | `8081` | Directory service HTTP port |
| `STORE_PORT` | `8082` | Photo Store service HTTP port |
| `MYSQL_DSN` | `root:@tcp(127.0.0.1:3306)/haystack?parseTime=true` | MySQL connection string |
| `REDIS_ADDR` | `127.0.0.1:6379` | Redis server address |
| `DATA_DIR` | `./data` | Folder storing `volume_*.dat` files |
| `CACHE_TTL` | `10m` | TTL for Redis cache entries |
