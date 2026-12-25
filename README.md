# NanoGate

<p align="center">
  <strong>零依赖、纯 Java 21 虚拟线程实现的高并发 HTTP 反向代理、API 网关与实时流量监控大屏</strong>
</p>

<p align="center">
  <a href="https://github.com/yunmmal/NanoGate/actions/workflows/build.yml"><img alt="CI" src="https://github.com/yunmmal/NanoGate/actions/workflows/build.yml/badge.svg"></a>
  <img alt="Java" src="https://img.shields.io/badge/Java-21%20LTS%20(Virtual%20Threads)-ED8B00?logo=openjdk">
  <img alt="Jar" src="https://img.shields.io/badge/Binary-~40%20KB%20Zero--Dep%20JAR-16A34A">
  <img alt="Tests" src="https://img.shields.io/badge/Tests-14%20Passing-22C55E">
  <img alt="License" src="https://img.shields.io/badge/License-MIT-blue">
</p>

`NanoGate` 是一个纯 JDK 21 从零手写的**迷你版 Nginx + API 治理网关**（~40 KB 单 JAR，零外部依赖）：集成了 Nginx 同款**平滑加权轮询**、**最少连接 / IP 哈希负载均衡**、**按客户端 IP 隔离的令牌桶限流**、**三态熔断器**、**后台主动健康检查**、**故障自动重试转移**、**配置文件零停机热更新**，以及开箱即用的**浏览器实时监控面板**（`/_nanogate/`）与 **Prometheus 指标接口**。

---

## 网关请求治理架构

```mermaid
flowchart LR
    C["客户端请求 (HTTP/1.1)"] --> RL["TokenBucketRateLimiter<br/>按客户端 IP 令牌桶限流"]
    RL -->|"超限"| R429["HTTP 429 Too Many Requests"]
    RL -->|"放行"| RT["最长前缀路由表<br/>支持配置文件热更新"]
    RT --> LB["LoadBalancer<br/>平滑加权轮询 / 最少连接 / IP-Hash"]
    LB --> CB["CircuitBreaker<br/>CLOSED ↔ OPEN ↔ HALF_OPEN"]
    CB -->|"5xx/断连自动重试下一节点"| UP["上游后端集群<br/>HealthChecker 主动探测 /health"]
    C -.->|"管理面"| DASH["/_nanogate/ 实时暗色大屏<br/>/_nanogate/metrics & /prometheus"]
```

---

## 实测性能与分流精度（Java 21）

运行 `java -jar nanogate.jar benchmark --requests 2400 --concurrency 16` 实测（每请求建立完整短连接端到端转发）：

| 指标 | 实测结果 | 说明 |
| :--- | :--- | :--- |
| **总请求数 / 成功率** | **`2,400 / 2,400 (100%)`** | 16 虚拟线程并发端到端真实 Socket 转发 |
| **端到端吞吐量** | **`3,279 req/sec`** | 含代理头注入、令牌桶与熔断器全链路 |
| **延迟分位数** | **P50 `3.86 ms` · P95 `8.97 ms` · P99 `25.63 ms`** | 循环延迟环实时统计 |
| **Nginx 平滑加权分流精度** | `w=5` → **1200** · `w=3` → **720** · `w=2` → **480** | 精确吻合 `50% : 30% : 20%` |

---

## 快速上手（3 秒打开实时监控大屏）

### 1. 一键启动演示集群（推荐）
直接双击 **`nanogate-demo.bat`**（或在终端运行 `java -jar nanogate.jar demo --port 8080`）：
- 自动拉起 **3 个模拟后端服务**（权重 5:3:2）+ NanoGate 网关；
- 浏览器打开 **`http://127.0.0.1:8080/_nanogate/`**，点击页面按钮即可实时观看 **200 OK 流量分流** 与 **429 令牌桶限流拦截** 动画！

### 2. 自定义路由配置启动（支持不重启热更新）
编辑 `nanogate.conf` 后运行：
```powershell
java -jar nanogate.jar start --config nanogate.conf --port 8080
```
运行期间修改 `nanogate.conf` 中的策略、权重或限流参数，网关将在 1 秒内原子切换路由配置且不中断现有请求。

### 3. 从源码编译、运行 14 项测试与压测
```powershell
powershell -ExecutionPolicy Bypass -File .\build.ps1 -RunTests -RunBenchmarks
```

---

## 开源协议
本项目基于 [MIT License](LICENSE) 开源。
