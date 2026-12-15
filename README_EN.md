# Imitator: An Efficient Shared Mempool Protocol with Application to Byzantine Fault Tolerance

This project is based on the original [Bamboo-Stratus](https://github.com/gitferry/bamboo) project and implements an efficient shared mempool protocol featuring a **Reed-Solomon erasure coding** based microblock dispersal mechanism (DisMem Mempool).

---

## Key Modifications

### Core Changes

1. **DisMem Mempool** (`mempool/dismem.go`)
   - Serializes microblocks and encodes them into N chunks using Reed-Solomon coding
   - Each chunk is sent only to the corresponding node (Index = NodeID)
   - Original microblock can be reconstructed from f+1 chunks
   - Merkle Tree proofs are generated for chunk integrity verification

2. **New Data Structures** (`blockchain/block.go`)
   - `MBChunk`: microblock chunk structure
   - `PayloadMBlist`: payload containing only microblock hash list (for DisMem)

3. **Replica Extensions** (`replica/replica.go`)
   - `HandleMBChunk`: handles received chunks
   - `GenerateMicroblockChunk`: generates and disperses chunks
   - `broadcastMBChunk` / `listenMBChunks`: chunk broadcast management

### Experimental Tools

- `bin/collect_*.py`: scripts for extracting statistics from logs
- `stratus-plot/`: Python plotting scripts
- `stats/`: experimental results storage

---

## How to Run

### Prerequisites

1. Install [Go 1.24+](https://go.dev/dl/)

2. Clone or download the source code

### Simulation Mode

```bash
cd bamboo/bin
```

#### 1. Build Programs

```bash
go build ../server
go build ../client
```

#### 2. Configure Node Addresses

Modify `ips.txt` file, one IP per line:
```
127.0.0.1
127.0.0.1
127.0.0.1
127.0.0.1
```
For local testing, use `127.0.0.1`. Ports will automatically increment starting from 8070.

#### 3. Configure Parameters

Modify `config.json` (or use `local_config.json`). Key parameters:

```json
{
  "address": {
    "1": "tcp://127.0.0.1:3735",
    "2": "tcp://127.0.0.1:3736",
    "3": "tcp://127.0.0.1:3737",
    "4": "tcp://127.0.0.1:3738"
  },
  "N": 4,                    // Total number of nodes
  "byzNo": 0,                // Number of Byzantine nodes
  "Q": 3,                    // Acknowledgment threshold (should be 2f+1)
  "bsize": 20,               // Number of microblocks per proposal
  "msize": 20,               // Microblock size in bytes
  "memsize": 1000,           // Mempool capacity
  "mem_type": "dis",         // ← Key: use our DisMem implementation
  "threshold": 3,            // General policy setting

  "benchmark": {
    "T": 120,                // Experiment duration (seconds)
    "Throttle": 3000,        // Client sending rate (tx/s)
    "Concurrency": 2000,     // Number of concurrent clients
    "Distribution": "uniform"
  }
}
```

**Mempool Type Options**:
- `"naive"`: Original naive implementation (direct broadcast of complete microblocks)
- `"ack"`: Acknowledgment-based implementation (requires sufficient acks for stability)
- `"dis"`: **Our Reed-Solomon chunking implementation**

Set `hasher` in the JSON configuration to choose the hash for block, microblock, and transaction IDs. Use `sha3_256` for standard SHA3-256 (the default), `sm3` for GB/T 32905-2016, or `keccak_256` for legacy Keccak-256. All nodes in a cluster must use the same setting. Changing the algorithm changes the IDs.

#### 4. Start Server

```bash
./simulation.sh
```

This starts all nodes in the background. Log files are named `server.xxx.log`.

#### 5. Start Client

```bash
./runClient.sh 10
```
The number specifies the number of clients.

#### 6. Monitor Performance

Access in browser:
```
http://127.0.0.1:8070/query
```
This displays throughput, latency, view time, and other statistics.

#### 7. Stop Programs

```bash
./closeClient.sh  # Stop clients first
./stop.sh         # Then stop servers
```

---

## Technical Details

### Reed-Solomon Chunking Mechanism

For `N` nodes, DisMem uses `floor((N-1)/3)+1` data shards and uses the remaining shards for parity. Above 256 shards, it uses Leopard GF16 and pads each shard to a multiple of 64 bytes. A 1,000-node cluster uses 334 data shards and 666 parity shards. Upgrade all nodes to the same encoder version because shards from the previous encoder are incompatible.

1. **Dispersal Phase** (Proposer)
   - Generate microblock after receiving sufficient transactions
   - Serialize microblock using Gob encoding
   - Encode into N chunks using Reed-Solomon (data chunks + parity chunks)
   - Generate Merkle Proof for each chunk
   - Send chunk i to node i

2. **Collection Phase** (Replica)
   - Collect chunks from other nodes
   - Verify Merkle Proof for each chunk
   - When f+1 chunks are received, decode and reconstruct the original microblock

3. **Advantages**
   - Reduced network bandwidth consumption (compared to full broadcast)
   - Improved fault tolerance (can recover from partial chunk loss)
   - Suitable for WAN environments

---

## Configuration Parameters

| Parameter | Description | Recommended Value |
|-----------|-------------|-------------------|
| `N` | Total number of nodes | 4, 7, 13, 16 |
| `byzNo` | Number of Byzantine nodes | 0 (for experiments) |
| `Q` | Acknowledgment threshold (2f+1) | 3 (for 4 nodes) |
| `bsize` | Microblocks per proposal | 20 |
| `msize` | Microblock size in bytes | 20-1000 |
| `mem_type` | Mempool type | `"dis"` |
| `gossip` | Enable gossip | `false` |
| `Throttle` | Client sending rate | 1000-10000 |

---

## Data Collection

After running experiments, use these scripts to collect data:

```bash
cd bamboo/bin

# Collect throughput and latency
python3 collect_throughput.py
```

Use Python scripts in `stratus-plot/` to generate plots:

```bash
cd stratus-plot/workload
python3 zipfian.py
```

---

## Monitoring Metrics

The browser query page shows:

- **Throughput**: Transaction commit rate (txs/s)
- **Latency**: Average confirmation latency
- **View Time**: Average view duration
- **Microblocks**: Total, redundant, missing counts
- **Hops**: Average transmission hops
- **Disperse**: Chunk dispersal statistics

---

## Pre-run Checklist

### Environment Setup

1. **Ensure Go version >= 1.24**
   ```bash
   go version
   ```

2. **Download dependencies**
   ```bash
   cd /path/to/Hamster-B
   go mod download
   ```

3. **Test compilation**
   ```bash
   cd bamboo/bin
   go build ../server
   go build ../client
   ```
   If successful, `server` and `client` executables will be generated.

### Common Issues

1. **ips.txt line count mismatch**
   - Lines in `bin/ips.txt` must equal the number of nodes configured in `config.json`
   - Example: 4 nodes require 4 lines of `127.0.0.1` in `ips.txt`

2. **Port conflicts**
   - TCP ports start from 3735 and increment
   - HTTP monitoring ports start from 8070 and increment
   - If ports are occupied, modify addresses in `config.json`

3. **Config file location**
   - Ensure `config.json` or `local_config.json` is in `bamboo/bin/` directory
   - `simulation.sh` uses `config.json` by default

### Quick Start for Local Testing

Use `local_config.json` for 4-node local testing:

```bash
cd bamboo/bin

# Build
go build ../server
go build ../client

# Ensure ips.txt has 4 lines
echo -e "127.0.0.1\n127.0.0.1\n127.0.0.1\n127.0.0.1" > ips.txt

# Start server
./simulation.sh

# In a new terminal, start client
./runClient.sh 10
```

---

## License

This project inherits the license from the original Bamboo-Stratus project.

---

## Disclaimer

⚠️ **For academic research purposes only.** Not intended for production use.
