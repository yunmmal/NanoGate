# NanoGate v2.0 — 高并发 HTTP 反向代理网关 × 内置 LogiKV LSM-Tree 存储引擎

[![Build & Test](https://github.com/yunmmal/NanoGate/actions/workflows/build.yml/badge.svg)](https://github.com/yunmmal/NanoGate/actions/workflows/build.yml)
[![Release](https://img.shields.io/github/v/release/yunmmal/NanoGate)](https://github.com/yunmmal/NanoGate/releases)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

**NanoGate v2.0** 将原独立开源的 **LogiKV（手写 LSM-Tree 持久化数据库 + Redis RESP2 服务端）** 深度融合进 **NanoGate（高并发 API 网关）**，纯 **Java 21 LTS 零任何第三方 JAR**（单包 `nanogate.jar` 仅 **89 KB**）。

> **说人话版本**：它相当于把 **「迷你版 Nginx/网关 + 迷你版 Redis/RocksDB」** 融进了一个进程里。前端流量进来后：
> 1. 先过**令牌桶限流**防刷爆；
> 2. 查内置的 **LogiKV LSM-Tree 磁盘持久化缓存**（命中直接微秒级返回 `X-NanoGate-Cache: HIT`，**网关重启也不丢热缓存**）；
> 3. 未命中再按 **Nginx 同款平滑加权轮询 / 最少连接 / IP-Hash** 转发给后端，挂了自动重试+三态熔断，并顺手写入 LSM 缓存；
> 4. 同时开放标准 **Redis RESP2（6379 端口）**——你直接用 `redis-cli -p 6379` 就能实时查看、修改或 `DEL` 清理网关正在用的缓存，也可以把它当独立的 LSM-Tree KV 数据库用！

---

## 一体化融合架构

```mermaid
flowchart TB
    CLIENT["HTTP 客户端 / 浏览器"] -->|"HTTP/1.1 :8080"| GW["NanoGate HTTP 网关<br/>(Java 21 Virtual Threads)"]
    REDIS["redis-cli / RESP2 客户端"] -->|"Redis RESP2 :6379"| RESP["RespServer<br/>(共享同一 LSM 引擎实例)"]

    GW --> RL["Token Bucket 限流器<br/>(按客户端 IP 隔离 · HTTP 429)"]
    RL --> CACHE{"GET 请求查<br/>LogiKV LSM 缓存"}
    CACHE -->|"HIT (X-NanoGate-Cache: HIT)"| CLIENT
    CACHE -->|"MISS"| LB["负载均衡器<br/>SWRR / Least-Conn / IP-Hash"]
    LB --> CB["三态熔断器 + 故障重试"]
    CB --> UP["后端集群 (主动 /health 探活)"]
    UP -->|"200 OK 写回缓存 (带 TTL)"| LSM

    subgraph LSM["内置 LogiKV LSM-Tree 持久化引擎"]
        WAL["CRC32 Write-Ahead Log<br/>(断电尾撕裂自动截断恢复)"]
        MEM["手写 SkipList MemTable"]
        SST["L0/L1 不可变 SSTable<br/>(4KB 块二分 + 1% 布隆过滤器)"]
        COMP["K-Way 优先队列 Compaction<br/>(版本去重 · Tombstone/TTL 垃圾回收)"]
    end

    CACHE <--> LSM
    RESP <--> LSM
    GW --> DASH["实时监控大屏 /_nanogate/<br/>Metrics JSON · Prometheus · 一键清缓存/压缩"]
```

---

## 核心技术亮点

### 1. API 网关与流量治理（`com.yunmmal.nanogate.core` & `proxy`）
- **Java 21 Virtual Threads**：每连接一个轻量虚拟线程，极低内存开销轻松支撑高并发。
- **三大负载均衡策略**：Nginx 同款平滑加权轮询（SWRR）、最少活跃连接（Least-Connections）、一致性 IP-Hash。
- **完整弹性治理**：每 IP 令牌桶限流（返回 `429 Too Many Requests` + `Retry-After`）、三态熔断器（`CLOSED → OPEN → HALF_OPEN`）、后台主动健康检查、后端 `5xx`/超时自动重试切换、配置文件零停机热更新。
- **可视化暗黑监控大屏**：内置 `/_nanogate/` 实时查看请求量、P50/P99 延迟、缓存命中率、LSM-Tree 内部状态（MemTable/L0/L1/BloomSkips），支持网页一键压测、清空 LSM 缓存与触发 Compaction，同时暴露 `/_nanogate/prometheus`。

### 2. 内置 LogiKV LSM-Tree 持久化引擎（`com.yunmmal.nanogate.kv`）
- **手写 SkipList MemTable + CRC32 WAL**：所有写入先落盘 WAL，启动自动回放；实测模拟断电撕裂尾部字节与单字节位翻转均能精准截断恢复、零数据错乱。
- **4 KB 数据块 SSTable + 布隆过滤器 + K 路归并 Compaction**：不存在的 Key **99.80% 被布隆过滤器直接拦截**（0 次磁盘读）；多级表自动按序归并清理过期 TTL 与墓碑删除标记。
- **共享引擎的 Redis RESP2 服务端（`:6379`）**：原生实现 RESP2 线协议（`PING/SET/GET/DEL/EXISTS/MSET/MGET/SCAN/FLUSHMEM/COMPACT/INFO`，支持 `EX/PX` TTL），与 HTTP 网关实时共享同一份 LSM-Tree 状态。

---

## 实测性能基准（Benchmark）

在本地 Windows JDK 21（12 核）运行 `java -jar nanogate.jar benchmark` 实测数据：

### A. HTTP 反向代理端到端压测（16 虚拟线程并发，2,400 请求）
| 指标 | 实测结果 |
| :--- | :--- |
| **总吞吐量** | **3,758 req/sec**（2,400/2,400 全部 200 OK） |
| **端到端延迟** | **P50 = 3.48 ms** · **P95 = 6.70 ms** · **P99 = 24.30 ms** |
| **SWRR 5:3:2 精确分配** | `backend-A = 1200` · `backend-B = 720` · `backend-C = 480`（零误差） |

### B. 内置 LogiKV LSM-Tree & RESP2 压测
| 工作负载 | 操作数 | 吞吐量 (Ops/sec) | P50 (us) | P99 (us) | 说明 |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **Sequential PUT (128B + WAL)** | 20,000 | **63,616** | 4.2 | 33.6 | 自动 Flush 16 次、Compaction 3 次 |
| **Random GET (Existing SSTable)** | 20,000 | **123,171** | 5.2 | 25.3 | 4 KB 数据块二分查找 |
| **Missing-Key GET (Bloom Filter)** | 20,000 | **851,836** | **0.3** | 4.4 | **布隆跳过率 99.80%**（仅 201 次读盘） |
| **Mixed 50/50 Concurrent (8 线程)** | 20,000 | **53,713** | 108.4 | 302.1 | `ReadWriteLock` + 并发定位读盘 |
| **TCP Redis RESP2 (4 虚拟线程)** | 8,000 | **25,201** | 136.7 | 358.3 | 标准 Redis 协议回路实测 |

---

## 快速使用

### 方式一：双击一键体验（推荐）
- **启动一体化集群（网关 + 3 模拟后端 + LSM 缓存 + Redis 6379）**：双击 **`nanogate-demo.bat`**
  - 浏览器打开监控大屏：`http://127.0.0.1:8080/_nanogate/`
  - 代理请求入口：`http://127.0.0.1:8080/api/hello`（观察响应头 `X-NanoGate-Cache: MISS → HIT`）
  - Redis 客户端直连共享存储：`redis-cli -p 6379`（试试 `SCAN gw:cache:` 或 `DEL gw:cache:/api/hello`！）
- **独立打开 LogiKV 交互数据库终端**：双击 **`nanogate-kv-shell.bat`**（支持 `SET/GET/DEL/SCAN/FLUSH/COMPACT/STATS/BENCH`）

### 方式二：命令行全模式
```powershell
# 1. 启动演示集群（HTTP 8080 + Redis RESP2 6379 + 3 后端）
java -jar nanogate.jar demo --port 8080 --resp-port 6379

# 2. 使用配置文件启动（支持运行中修改 nanogate.conf 热更新）
java -jar nanogate.jar start --config nanogate.conf --port 8080

# 3. 单独作为 Redis RESP2 持久化 KV 数据库运行
java -jar nanogate.jar kv-server --port 6379 --dir ./nanogate-data

# 4. 打开交互式 LSM-Tree 终端
java -jar nanogate.jar kv-shell --dir ./nanogate-data

# 5. 运行双引擎全量压测
java -jar nanogate.jar benchmark --requests 2400 --concurrency 16 --kv-ops 20000
```

### 方式三：零依赖本地编译 + 38 项自动化验证测试
```powershell
powershell -ExecutionPolicy Bypass -File .\build.ps1 -RunTests -RunBenchmarks
```
或直接双击 `build.bat`。测试套件涵盖 **14 项网关核心测试 + 5 项网关×LSM 融合端到端测试（缓存命中、TTL 过期刷新、重启 WAL 续命命中、RESP2 实时清网关缓存、管理接口）+ 19 项 LogiKV 存储/WAL 崩溃恢复/并发/RESP2 测试 = 共 38 项全通过**。

---

## 演进说明
> 原独立仓库 [`yunmmal/LogiKV`](https://github.com/yunmmal/LogiKV) 已于 **v2.0.0** 完整整合入本仓库并归档，所有存储引擎源码、19 项崩溃恢复测试与 Redis RESP2 服务均完整保留在 `com.yunmmal.nanogate.kv.*` 中。

## License

MIT License — 详见 [LICENSE](LICENSE)。
