# Imitator: An Efficient Shared Mempool Protocol with Application to Byzantine Fault Tolerance

本项目基于原始的 [Bamboo-Stratus](https://github.com/gitferry/bamboo) 项目，实现了一个高效的共享 Mempool 协议，核心采用 **Reed-Solomon 纠删码** 的 microblock 分片广播机制（DisMem Mempool）。

---

## 我们做了什么修改

### 核心修改

1. **新增 DisMem Mempool** (`mempool/dismem.go`)
   - 将 microblock 序列化后用 Reed-Solomon 编码分成 N 个 chunk
   - 每个 chunk 只发送给对应索引的节点（Index = NodeID）
   - 收到 f+1 个 chunk 后即可解码恢复原 microblock
   - 使用 Merkle Tree 生成 Proof 验证 chunk 完整性

2. **新增数据结构** (`blockchain/block.go`)
   - `MBChunk`: microblock 的分片结构
   - `PayloadMBlist`: 只包含 microblock 哈希列表的载荷（用于 DisMem）

3. **Replica 扩展** (`replica/replica.go`)
   - `HandleMBChunk`: 处理收到的 chunk
   - `GenerateMicroblockChunk`: 生成并广播 chunk
   - `broadcastMBChunk` / `listenMBChunks`: chunk 广播管理

### 实验工具

- `bin/collect_*.py`: 从日志中提取统计数据
- `stratus-plot/`: Python 绘图脚本
- `stats/`: 实验结果存储

---

## 如何运行

### 环境准备

1. 安装 [Go 1.24+](https://go.dev/dl/)

2. 克隆或下载项目源码

### 模拟模式运行

```bash
cd bamboo/bin
```

#### 1. 构建程序

```bash
go build ../server
go build ../client
```

#### 2. 配置节点地址

修改 `ips.txt` 文件，每行一个节点 IP：
```
127.0.0.1
127.0.0.1
127.0.0.1
127.0.0.1
```
本地测试使用 `127.0.0.1`，端口会自动从 8070 开始递增。

#### 3. 配置参数

修改 `config.json`（或使用 `local_config.json`），关键参数：

```json
{
  "address": {
    "1": "tcp://127.0.0.1:3735",
    "2": "tcp://127.0.0.1:3736",
    "3": "tcp://127.0.0.1:3737",
    "4": "tcp://127.0.0.1:3738"
  },
  "N": 4,                    // 节点总数
  "byzNo": 0,                // 拜占庭节点数量
  "Q": 3,                    // 确认门限（应设为 2f+1）
  "bsize": 20,               // 每个提案包含的 microblock 数量
  "msize": 20,               // microblock 字节大小
  "memsize": 1000,           // mempool 容量
  "mem_type": "dis",         // ← 关键：使用我们的 DisMem 版本
  "threshold": 3,            // 通用策略配置

  "benchmark": {
    "T": 120,                // 实验时长（秒）
    "Throttle": 3000,        // 客户端发送速率（tx/s）
    "Concurrency": 2000,     // 并发客户端数
    "Distribution": "uniform"
  }
}
```

**Mempool 类型选项**：
- `"naive"`: 原版朴素实现（直接广播完整 microblock）
- `"ack"`: 基于确认的实现（需要收到足够 ack 才稳定）
- `"dis"`: **我们的 Reed-Solomon 分片实现**

在 JSON 中用 `hasher` 选择区块、微块和交易 ID 的哈希算法。可选值为 `sha3_256`（默认，标准 SHA3-256）、`sm3`（GB/T 32905-2016）和 `keccak_256`（legacy Keccak-256）。验收要求 SHA3-256 时使用 `sha3_256`。同一集群的节点须使用相同的值，切换算法会改变 ID。

#### 4. 启动服务器

```bash
./simulation.sh
```

这会在后台启动所有节点，日志文件为 `server.xxx.log`。

#### 5. 启动客户端

```bash
./runClient.sh 10
```
数字表示客户端数量。

#### 6. 监控性能

在浏览器中访问：
```
http://127.0.0.1:8070/query
```
将显示吞吐量、延迟、View 时间等统计信息。

#### 7. 停止程序

```bash
./closeClient.sh  # 先停止客户端
./stop.sh         # 再停止服务器
```

---

## 原理说明

### Reed-Solomon 分片机制

DisMem 根据节点数 `N` 取 `floor((N-1)/3)+1` 个数据分片，其余为校验分片。超过 256 片时使用 Leopard GF16，分片长度填充到 64 字节的整数倍。1,000 个节点对应 334 个数据片和 666 个校验片。升级时，每个节点都需要使用同一版本的编码器，旧版分片与新版不兼容。

1. **分片阶段**（Proposer）
   - 收到足够交易后生成 microblock
   - 用 Gob 序列化 microblock
   - 用 Reed-Solomon 编码生成 N 个 chunk（数据块 + 校验块）
   - 为每个 chunk 生成 Merkle Proof
   - 将 chunk i 发送给节点 i

2. **收集阶段**（Replica）
   - 收集来自其他节点的 chunk
   - 验证每个 chunk 的 Merkle Proof
   - 当收到 f+1 个 chunk 时，用 Reed-Solomon 解码恢复原 microblock

3. **优势**
   - 减少网络带宽消耗（相比完整广播）
   - 提高容错性（丢失部分 chunk 仍可恢复）
   - 适合 WAN 环境

---

## 配置参数说明

| 参数 | 说明 | 推荐值 |
|------|------|--------|
| `N` | 节点总数 | 4, 7, 13, 16 |
| `byzNo` | 拜占庭节点数 | 0（实验时） |
| `Q` | 确认门限 (2f+1) | 3 (4节点时) |
| `bsize` | 每提案 microblock 数 | 20 |
| `msize` | microblock 字节大小 | 20-1000 |
| `mem_type` | mempool 类型 | `"dis"` |
| `gossip` | 是否启用 gossip | `false` |
| `Throttle` | 客户端发送速率 | 1000-10000 |

---

## 实验数据收集

运行实验后，使用以下脚本收集数据：

```bash
cd bamboo/bin

# 收集吞吐量和延迟
python3 collect_throughput.py
```

使用 `stratus-plot/` 中的 Python 脚本生成图表：

```bash
cd stratus-plot/workload
python3 zipfian.py
```

---

## 监控指标

在浏览器查询页面可以看到：

- **吞吐量**: 事务提交速度 (txs/s)
- **延迟**: 平均确认延迟
- **View Time**: 平均 View 持续时间
- **Microblocks**: 总数、冗余数、缺失数
- **Hops**: 平均传输跳数
- **Disperse**: 分片广播统计

---

## 注意事项

⚠️ **仅用于学术研究目的**，生产环境请勿使用。

### 运行前检查

1. **确保 Go 版本 >= 1.24**
   ```bash
   go version
   ```

2. **下载依赖**
   ```bash
   cd /path/to/Hamster-B
   go mod download
   ```

3. **编译测试**
   ```bash
   cd bamboo/bin
   go build ../server
   go build ../client
   ```
   如果编译成功，会生成 `server` 和 `client` 可执行文件。

### 常见问题

1. **ips.txt 行数与配置不匹配**
   - `bin/ips.txt` 中的行数必须等于 `config.json` 中配置的节点数
   - 例如：4个节点则 `ips.txt` 应该有 4 行 `127.0.0.1`

2. **端口占用**
   - TCP 端口从 3735 开始递增
   - HTTP 监控端口从 8070 开始递增
   - 如果端口被占用，修改 `config.json` 中的地址

3. **配置文件位置**
   - 确保 `config.json` 或 `local_config.json` 在 `bamboo/bin/` 目录下
   - `simulation.sh` 默认使用 `config.json`

### 本地测试快速启动

使用 `local_config.json` 进行 4 节点本地测试：

```bash
cd bamboo/bin

# 编译
go build ../server
go build ../client

# 确认 ips.txt 有 4 行
echo -e "127.0.0.1\n127.0.0.1\n127.0.0.1\n127.0.0.1" > ips.txt

# 启动服务器
./simulation.sh

# 新开终端，启动客户端
./runClient.sh 10
```
