package blockchain

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"labrpc"
	"sync"
	"sync/atomic"
	"time"
)

//
// A Go object implementing a single Blockchain peer.
//
type Blockchain struct {
	mu    sync.Mutex          // Lock to protect shared access to this peer's state
	peers []*labrpc.ClientEnd // RPC end points of all peers
	me    int                 // this peer's index into peers[]

	difficulty   int
	chain        []Block
	pendingBlock *Block
	command      chan string
	dead         int32
}

//
// the tester calls Kill() when a Blockchain instance won't
// be needed again. you are not required to do anything
// in Kill(), but it might be convenient to (for example)
// turn off debug output from this instance.
//
func (bc *Blockchain) Kill() {
	atomic.StoreInt32(&bc.dead, 1)
}

func (bc *Blockchain) killed() bool {
	return atomic.LoadInt32(&bc.dead) == 1
}

func calculateHash(b Block) string {
	record := fmt.Sprintf("%d%d%s%s%d", b.Index, b.Timestamp, b.Data, b.PreviousHash, b.Nonce)
	sum := sha256.Sum256([]byte(record))
	return hex.EncodeToString(sum[:])
}

func hasLeadingZeroBits(hashHex string, difficulty int) bool {
	if difficulty <= 0 {
		return true
	}
	raw, err := hex.DecodeString(hashHex)
	if err != nil {
		return false
	}
	fullBytes := difficulty / 8
	remBits := difficulty % 8
	if fullBytes > len(raw) {
		return false
	}
	for i := 0; i < fullBytes; i++ {
		if raw[i] != 0 {
			return false
		}
	}
	if remBits > 0 {
		if fullBytes >= len(raw) {
			return false
		}
		if raw[fullBytes]>>(8-remBits) != 0 {
			return false
		}
	}
	return true
}

func (bc *Blockchain) mineBlock(b Block) Block {
	b.Nonce = 0
	for {
		hash := calculateHash(b)
		if hasLeadingZeroBits(hash, bc.difficulty) {
			b.Hash = hash
			return b
		}
		b.Nonce++
	}
}

func (bc *Blockchain) isValidNewBlock(newBlock Block, prevBlock Block) bool {
	if newBlock.Index != prevBlock.Index+1 {
		return false
	}
	if newBlock.PreviousHash != prevBlock.Hash {
		return false
	}
	if calculateHash(newBlock) != newBlock.Hash {
		return false
	}
	if !hasLeadingZeroBits(newBlock.Hash, bc.difficulty) {
		return false
	}
	return true
}

//
// Function to mine first ever block for every peer's blockchain.
// The first block is genesis block.
//
func (bc *Blockchain) createGenesisBlock() {
	genesis := Block{
		Index:        0,
		Timestamp:    0,
		Data:         "Genesis Block",
		PreviousHash: "",
		Hash:         GENESIS_HASH,
		Nonce:        0,
	}
	bc.chain = append(bc.chain, genesis)
}

//
// Tester will invoke CreateNewBlock API on a peer for mining a new block.
// Tester will provide the Block data.
//
type CreateNewBlockArgs struct {
	BlockData string
}

type CreateNewBlockReply struct {
}

func (bc *Blockchain) CreateNewBlock(args *CreateNewBlockArgs, reply *CreateNewBlockReply) {
	bc.mu.Lock()
	lastBlock := bc.chain[len(bc.chain)-1]
	candidate := Block{
		Index:        lastBlock.Index + 1,
		Timestamp:    time.Now().UnixNano(),
		Data:         args.BlockData,
		PreviousHash: lastBlock.Hash,
	}
	bc.mu.Unlock()

	mined := bc.mineBlock(candidate)

	bc.mu.Lock()
	bc.pendingBlock = &mined
	bc.mu.Unlock()
}

//
// A blockchain peer will invoke DownloadBlockchain RPC on another blockchain
// peer to download its blockchain.
//
type DownloadBlockchainArgs struct {
}

type DownloadBlockchainReply struct {
	Chain []Block
}

func (bc *Blockchain) DownloadBlockchain(args *DownloadBlockchainArgs, reply *DownloadBlockchainReply) {
	bc.mu.Lock()
	defer bc.mu.Unlock()

	reply.Chain = make([]Block, len(bc.chain))
	copy(reply.Chain, bc.chain)
}

//
// Invoked by tester to instruct a blockchain peer to update it's blockchain
// after reconnection.
//
func (bc *Blockchain) DownloadBlockchainFromPeers() {
	var wg sync.WaitGroup
	var resMu sync.Mutex
	var chains [][]Block

	for i := range bc.peers {
		if i == bc.me {
			continue
		}
		wg.Add(1)
		go func(peerIdx int) {
			defer wg.Done()
			var args DownloadBlockchainArgs
			var reply DownloadBlockchainReply
			if bc.peers[peerIdx].Call("Blockchain.DownloadBlockchain", &args, &reply) {
				if len(reply.Chain) > 0 {
					resMu.Lock()
					chains = append(chains, reply.Chain)
					resMu.Unlock()
				}
			}
		}(i)
	}
	wg.Wait()

	bc.mu.Lock()
	defer bc.mu.Unlock()

	bestChain := bc.chain
	for _, c := range chains {
		if len(c) > len(bestChain) {
			bestChain = c
		} else if len(c) == len(bestChain) && len(c) > 0 {
			cLast := c[len(c)-1]
			bLast := bestChain[len(bestChain)-1]
			if cLast.Timestamp < bLast.Timestamp || (cLast.Timestamp == bLast.Timestamp && cLast.Hash < bLast.Hash) {
				bestChain = c
			}
		}
	}

	if len(bestChain) > 0 {
		bc.chain = make([]Block, len(bestChain))
		copy(bc.chain, bestChain)
	}
}

//
// Invoked by tester to instruct a blockchain peer to broadcast its pending created
// block to other peers. Invoked after mining new block on this peer.
// Unless all other peers agree on this pending block,
// it cant be added to the final blockchain of this peer.
//
func (bc *Blockchain) BroadcastNewBlock() {
	bc.mu.Lock()
	if bc.pendingBlock == nil {
		bc.mu.Unlock()
		return
	}
	block := *bc.pendingBlock
	bc.mu.Unlock()

	var wg sync.WaitGroup
	var resMu sync.Mutex
	approved := true

	for i := range bc.peers {
		if i == bc.me {
			continue
		}
		wg.Add(1)
		go func(peerIdx int) {
			defer wg.Done()
			args := AddBlockArgs{NewBlock: block}
			var reply AddBlockReply
			if bc.peers[peerIdx].Call("Blockchain.AddBlock", &args, &reply) {
				if !reply.Accepted {
					resMu.Lock()
					approved = false
					resMu.Unlock()
				}
			}
		}(i)
	}
	wg.Wait()

	bc.mu.Lock()
	defer bc.mu.Unlock()

	if approved {
		bc.tryAddOrReplaceBlockLocked(block)
	}
	bc.pendingBlock = nil
}

func (bc *Blockchain) tryAddOrReplaceBlockLocked(newBlock Block) bool {
	chainLen := len(bc.chain)
	if chainLen == 0 {
		return false
	}
	lastBlock := bc.chain[chainLen-1]
	if newBlock.Index == lastBlock.Index+1 {
		if bc.isValidNewBlock(newBlock, lastBlock) {
			bc.chain = append(bc.chain, newBlock)
			return true
		}
		return false
	}
	if newBlock.Index == lastBlock.Index && chainLen >= 2 {
		if newBlock.Hash == lastBlock.Hash {
			return true
		}
		prevBlock := bc.chain[chainLen-2]
		if bc.isValidNewBlock(newBlock, prevBlock) && (newBlock.Timestamp < lastBlock.Timestamp || (newBlock.Timestamp == lastBlock.Timestamp && newBlock.Hash < lastBlock.Hash)) {
			bc.chain[chainLen-1] = newBlock
			return true
		}
	}
	return false
}

//
// A blockchain peer will invoke AddBlock RPC on another blockchain peer
// to request for adding its newly mined block.
//
type AddBlockArgs struct {
	NewBlock Block
}

type AddBlockReply struct {
	Accepted bool
}

func (bc *Blockchain) AddBlock(args *AddBlockArgs, reply *AddBlockReply) {
	bc.mu.Lock()
	defer bc.mu.Unlock()

	reply.Accepted = bc.tryAddOrReplaceBlockLocked(args.NewBlock)
}

//
// Invoked by tester to get blockchain length and last block's hash.
//
func (bc *Blockchain) GetState() (int, string) {
	bc.mu.Lock()
	defer bc.mu.Unlock()

	blockchainSize := len(bc.chain)
	var lastBlockHash string
	if blockchainSize > 0 {
		lastBlockHash = bc.chain[blockchainSize-1].Hash
	}

	return blockchainSize, lastBlockHash
}

//
// the service or tester wants to create a Blockchain server. the ports
// of all the Blockchain servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
// Command channel is used by tester to instruct Broadcast and DownloadBlockchain
// commands to this blockchain peer.
//
func Make(peers []*labrpc.ClientEnd, me int, difficulty int, command chan string) *Blockchain {
	bc := &Blockchain{}
	bc.peers = peers
	bc.me = me
	bc.difficulty = difficulty
	bc.command = command

	bc.createGenesisBlock()

	go func() {
		for cmd := range command {
			if bc.killed() {
				return
			}
			switch cmd {
			case "Broadcast":
				bc.BroadcastNewBlock()
				command <- "Done"
			case "DownloadBlockchain":
				bc.DownloadBlockchainFromPeers()
				command <- "Done"
			}
		}
	}()

	return bc
}
