# Lab 4: Blockchain Ledger

A simplified distributed blockchain ledger implemented in Go using `labrpc` for peer-to-peer communication, SHA-256 Proof-of-Work mining, consensus on earliest timestamp, and chain synchronization on reconnection.

---

## 1. Directory Structure & Go Environment

### Project Directory Structure
```text
lab04/
├── blockchain/
│   ├── block.go        # Block struct and GENESIS_HASH constant
│   ├── blockchain.go   # Blockchain peer implementation (mining, RPCs, consensus, sync)
│   ├── config.go       # Test network and peer configuration
│   ├── test_test.go    # Test suite
│   └── go.mod          # Go module definition (replaces labrpc => ../labrpc)
├── labrpc/
│   ├── labrpc.go       # Provided RPC transport layer
│   └── go.mod          # Go module definition for labrpc
├── group.txt           # Team member names and IDs
├── Lab 4.pdf           # Lab assignment specification
└── README.md           # This file
```

### Go Environment (`GOROOT` & `GOPATH`)
- **Go Version:** `go1.27.1 windows/amd64`
- **`GOROOT`:** `C:\Program Files\Go`
- **`GOPATH`:** `C:\Users\Kimo Store\go`

> **Note:** `go.mod` files are included in `blockchain/` and `labrpc/` with `replace labrpc => ../labrpc`, so the project compiles and runs directly with `go test` without needing to copy files into `GOPATH/src`.

---

## 2. How to Run & Test

Open a terminal (PowerShell or Command Prompt) and navigate to the `blockchain` directory:

```powershell
cd "c:\Users\Kimo Store\Desktop\lab04\blockchain"
```

### Run All Lab 4 Tests
```powershell
go test -v -run 4
```

### Run Individual Tests
1. **Initial State (Genesis Block):**
   ```powershell
   go test -v -run TestInitialState4
   ```
   Verifies all peers start with a blockchain of length `1` (the genesis block).

2. **Basic Mining & Broadcast:**
   ```powershell
   go test -v -run TestBasicMine4
   ```
   Verifies `CreateNewBlock` mines a pending block without adding it to the chain until `BroadcastNewBlock` is called, and all peers reach length `2`.

3. **Multi-Mining:**
   ```powershell
   go test -v -run TestBasicMultiMining4
   ```
   Verifies sequential mining and broadcasting across multiple nodes (`6` blocks + genesis = length `7`).

4. **Concurrent Consensus:**
   ```powershell
   go test -v -run TestConsensus4
   ```
   Verifies that when multiple nodes mine and broadcast concurrently, all nodes converge on the same block (earliest timestamp, with hash tie-breaking) and have the same final hash.

5. **Reconnection & Chain Sync:**
   ```powershell
   go test -v -run TestReconnectConsensus4
   ```
   Disconnects peer `3`, mines blocks on the remaining peers, reconnects peer `3`, triggers `DownloadBlockchainFromPeers`, and verifies peer `3` syncs to the longest chain with the matching final hash.

---

## 3. Implementation Summary

- **`blockchain/block.go`:** Defines `Block` (`Index`, `Timestamp`, `Data`, `PreviousHash`, `Hash`, `Nonce`) and `GENESIS_HASH`.
- **`blockchain/blockchain.go`:**
  - `createGenesisBlock`: Initializes each peer's chain with the hardcoded genesis block.
  - `CreateNewBlock`: Mines a candidate block using SHA-256 Proof-of-Work (`Nonce` brute-force until the hash has `difficulty` leading zero bits) and stores it in `pendingBlock`.
  - `BroadcastNewBlock` & `AddBlock`: Broadcasts `pendingBlock` to peers; peers validate index, previous hash, SHA-256 hash, and difficulty, and resolve same-index conflicts by earliest timestamp (with hash tie-breaking).
  - `DownloadBlockchainFromPeers` & `DownloadBlockchain`: Downloads chains from peers and adopts the longest valid chain (or earliest last-block timestamp on equal length).
  - `GetState`, `Kill`, and `Make`: Thread-safe state inspection, shutdown, and command channel loop (`"Broadcast"`, `"DownloadBlockchain"`).
