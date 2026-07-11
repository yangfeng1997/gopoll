# Golang Reactor 网络模块设计

日期：2026-07-09

## 1. 定位

本文档定义工业级、高性能 Go Reactor 网络模块的第一版整体架构。

该模块是一个可复用的网络组件，不是完整游戏网关框架，也不是完整应用框架。它需要方便后续嵌入 app/module 系统、sidecar、游戏网关、路由服务或内部通信层。

目标范围：

- 开发语言：Go 1.26。
- 目标平台：仅 Linux x86_64。
- 正式支持协议：TCP、Unix Domain Socket。
- 预留协议：TLS、WebSocket、KCP。
- 主要负载：自定义二进制协议、长连接、低延迟、高吞吐、百万连接规模。
- 设计优先级：性能、稳定性、低 GC 压力、清晰可扩展。

第一版聚焦网络模块本身。它明确不包含后端节点管理、网关业务路由、玩家分片执行、服务发现、进程热重启编排或完整 app container。

## 2. 已确认架构决策

- 使用主从 Reactor 模型。
- 默认使用单个 `Acceptor`。
- 使用 `EventLoopGroup` 管理多个 `EventLoop`。
- 每个 `EventLoop` 使用一个长期运行的 goroutine。
- `Connection` 在整个生命周期内固定归属一个 owning `EventLoop`。
- 服务端 accept 得到的连接和客户端 dial 得到的连接都使用同一个 `Connection` 类型。
- 跨 goroutine 操作 `Connection` 必须 submit 回 owning `EventLoop`。
- 默认 `EventLoop` 数量为 `GOMAXPROCS`，支持配置覆盖。
- 默认开启 `SO_REUSEADDR` 和 `SO_REUSEPORT`，并支持配置关闭。
- 使用 `EventLoop` 本地 `TimingWheel`，由 Linux `timerfd` 驱动。
- 默认使用 in-loop 零拷贝 `PacketView`。
- off-loop 分发 packet 时，默认复制 payload 到 pooled buffer。
- 使用分层背压：connection、event loop、runtime。
- 提供小型生命周期接口，方便接入 app：`Init`、`AfterInit`、`BeforeShutdown`、`Shutdown`。
- 提供 logger 和 metrics hook，但普通 I/O 热路径不打日志。

## 3. 顶层架构

```text
┌────────────────────────────────────────────────────────────┐
│                       NetworkModule                        │
│ Init / AfterInit / BeforeShutdown / Shutdown               │
└───────────────────────────┬────────────────────────────────┘
                            │
┌───────────────────────────▼────────────────────────────────┐
│                         Reactor                            │
│ lifecycle / accept / dial / dispatch / shutdown             │
└──────────────┬──────────────────────────────┬──────────────┘
               │                              │
     ┌─────────▼─────────┐          ┌─────────▼─────────────┐
     │     Acceptor      │          │    EventLoopGroup      │
     │ listen + accept4  │          │ owns many EventLoops   │
     └─────────┬─────────┘          └─────────┬─────────────┘
               │                              │
               │                  ┌───────────▼──────────────┐
               └─────────────────►│        EventLoop N        │
                                  │ Poller / timer / tasks    │
                                  │ connections / pipeline    │
                                  └───────────┬──────────────┘
                                              │
                      ┌───────────────────────▼───────────────────────┐
                      │                    Connection                  │
                      │ fd / buffer / codec / session / backpressure   │
                      └───────────────────────┬───────────────────────┘
                                              │
               ┌──────────────────────────────▼──────────────────────┐
               │ Codec -> Packet -> Pipeline -> Handler / Scheduler  │
               └─────────────────────────────────────────────────────┘

Client/Connector 主动创建的连接同样注册到 EventLoopGroup，并复用同一套 Connection 路径。
```

## 4. 模块划分

### option

负责 `NetworkOption`，即网络模块顶层配置。

初始配置分组：

- `ListenerOption`：`ReuseAddr`、`ReusePort`、backlog、`TCPNoDelay`、keepalive。
- `EventLoopOption`：loop 数量、可选 OS thread 绑定。
- `PollerOption`：epoll 模式、最大事件数、wakeup 行为。
- `ConnectionOption`：最大连接数、读写限制、关闭行为。
- `BufferOption`：读 buffer 大小、写 buffer 大小、`MaxPacketSize`、`MaxFrameSize`、`SmallPacketSize`、`BlockSize`。
- `BackpressureOption`：connection、event loop、runtime 水位。
- `TimerOption`：tick 时长、wheel 大小。
- `CodecOption`：codec factory。
- `SchedulerOption`：可选 off-loop worker 配置。
- `ObservabilityOption`：logger 和 metrics hook。

默认配置集中放在 `network/option/defaults.go`，基础默认值使用常量表达；完整配置通过 `DefaultNetworkOption()` 生成。第一版建议包含以下默认项：

```text
DefaultNumEventLoop = 0，表示使用 runtime.GOMAXPROCS(0)
DefaultReuseAddr = true
DefaultReusePort = true
DefaultBacklog = 1024
DefaultReadBufferSize = 64KB
DefaultWriteBufferSize = 64KB
DefaultMaxPacketSize = 1MB
DefaultMaxFrameSize = DefaultMaxPacketSize
DefaultSmallPacketSize = 4KB
DefaultBlockSize = 8KB 或 16KB，最终由 benchmark 决定
DefaultTimingWheelTick = 100ms
DefaultTimingWheelSize = 1024
DefaultMaxPollEvents = 1024
DefaultReadBudget = 256KB
DefaultMaxPacketsPerRead = 64
DefaultConnHighWatermark = 1MB
DefaultConnHardLimit = 4MB
```

### module

定义网络模块嵌入外部 app 框架时需要的生命周期边界。

生命周期阶段：

- `Init`：解析配置，初始化 pool、event loop、codec registry、listener/client。
- `AfterInit`：启动 event loop、listener accept loop，以及已配置的 client/connector。
- `BeforeShutdown`：停止接收新连接，开始 drain。
- `Shutdown`：调用 Reactor 的非阻塞 `Shutdown()` 发起 teardown，再由外部生命周期 owner 调用 `Wait()` 等待 connection、poller、timerfd、worker 全部退出并释放 pool。handler/read goroutine 只调用 `Shutdown()`，不得在自身调用链中 `Wait()`。

该模块不负责进程信号、配置中心、服务发现、模块依赖排序或完整热重启编排。

### reactor

网络引擎编排层。

职责：

- 持有 `Acceptor`、`Client`、`EventLoopGroup`。
- 启动和停止网络组件。
- 协调优雅关闭：`Shutdown()` 非阻塞且幂等地发起关闭，`Wait()` 供外部 lifecycle owner 等待资源与 goroutine 完全退出；该拆分保证 handler 内重入 Shutdown 不会等待自身。
- 提供 listen、dial、模块状态等顶层 API。

### listener

封装 Linux TCP/UDS listener 初始化。

职责：

- 创建监听 socket。
- 根据配置设置 `SO_REUSEADDR` 和 `SO_REUSEPORT`。
- 设置 nonblocking 和 close-on-exec。
- 配置 backlog 和 TCP 选项。
- 将 listener fd 暴露给 `Acceptor`。

`SO_REUSEADDR` 和 `SO_REUSEPORT` 默认开启，方便开发和部署。配置仍然可关闭，因为 `SO_REUSEPORT` 允许多个进程或多个 listener 绑定同一个地址，生产环境里可能掩盖重复启动问题。这里的 `SO_REUSEPORT` 只是 listener socket 能力，不代表第一版网络模块内部管理多个 acceptor。

### acceptor

第一版使用单个 acceptor。

职责：

- 使用 `accept4` 接收连接。
- 设置 accepted socket 的选项。
- 执行全局连接准入限制。
- 通过 `EventLoopGroup` 负载均衡选择目标 `EventLoop`。
- 将连接注册任务提交给选中的 `EventLoop`。

第一版不实现多 acceptor，也不实现每个 loop 自己 accept。百万长连接场景的主要瓶颈通常不是 accept 速率，而是连接内存、心跳 timer、读写吞吐、慢客户端和 GC。多 acceptor、per-loop accept 或 SO_REUSEPORT 多 acceptor 作为未来扩展。

### client

通用主动连接客户端。

职责：

- 主动连接 TCP 或 UDS server。
- 使用与 accepted server connection 相同的 `Reactor`、`EventLoop`、`Connection`、`Codec`、`Pipeline` 路径。
- 暴露异步 send 和 close 语义。
- 后续可通过用户配置支持可选重连策略。

`client` 模块不关心 backend node、service kind、sidecar、control connection 或业务路由。

### connector

处理非阻塞 connect。

职责：

- 创建 TCP/UDS socket。
- 设置 nonblocking 和 socket option。
- 发起非阻塞 connect。
- 将 connect 完成事件注册到某个 `EventLoop`。
- 通过 `TimingWheel` 执行 connect timeout。
- connect 成功后创建 `Connection`。

### eventloopgroup

管理所有 `EventLoop` 实例。

它类似 Netty 的 `EventLoopGroup`。在 muduo 里最接近的概念是 `EventLoopThreadPool`；Go 里不建议使用 `ThreadPool` 这个名字，因为 API 表达的是 event loop，而不是直接暴露 thread。

职责：

- 创建、启动、停止 `EventLoop` 实例。
- 为 accepted 或 dialed connection 选择目标 loop。
- 向目标 loop 提交 command。
- 跟踪每个 loop 的负载：连接数、pending write bytes、task queue size、timer lag。
- 为未来 CPU affinity 和 NUMA 策略预留能力。

### eventloop

单个 Reactor 执行单元。

职责：

- 持有一个 `Poller`。
- 持有一个 `timerfd` 和一个 `TimingWheel`。
- 持有该 loop 下所有 connection 的连接表。
- 处理读写事件。
- 执行 loop-local task。
- 推进 timer。
- 执行轻量 in-loop pipeline 逻辑。
- flush 写队列。

一个 `EventLoop` 通常运行在一个长期 goroutine 中。可选开启 `runtime.LockOSThread`，用于更严格的 CPU/cache 行为控制。

### poller

Linux-only epoll 抽象。

职责：

- 封装 `epoll_create1`、`epoll_ctl`、`epoll_wait`。
- 管理 socket fd 事件。
- 管理跨 goroutine 唤醒用的 `eventfd`。
- 管理 `timerfd` readiness。
- 提供 add、modify、delete、wait、wakeup API。

`Poller` 不持有 connection 状态，也不持有业务状态。

### connection

统一连接对象，服务端 accepted connection 和客户端 dialed connection 都使用它。

职责：

- 持有 fd 和 network type。
- 跟踪 role：accepted 或 dialed。
- 存储 owning `EventLoopID`。
- 存储 `ConnectionID` 和 `Generation`。
- 持有 inbound 和 outbound buffer。
- 持有 codec state。
- 持有可选 session/user data。
- 持有 connection 级背压状态。
- 暴露异步 write 和 close API。

Connection ownership 规则：

```text
只有 owning EventLoop 的内部调用链可以直接修改 Connection 内部状态。
任何外部可调用的 Connection API，无论调用方来自哪个 goroutine，都必须向 owning EventLoop 提交 command。
EventLoop 处理 I/O/command 时调用独立的 unexported direct method；该调用关系本身就是 owner capability。
```

禁止用共享 `bool` 或 `atomic.Bool`（例如 `InLoop()`）判断“当前 goroutine 是否为 owner”。这类状态最多只能表示 loop 正在运行，不能识别调用 goroutine；当 owner loop 运行时，其他 goroutine 也会读到相同值，从而错误地进入 direct path。第一版不暴露 `InLoop()` 身份查询。

写入规则：

```text
external Connection.Write(packet), from any goroutine
  -> create WriteCommand
  -> submit it to the owning EventLoop

owning EventLoop handles WriteCommand or loop-local I/O callback
  -> call unexported direct write method
  -> try write/writev immediately
  -> enqueue remaining data if EAGAIN or partial write
```

第一版中，connection 本身不会迁移到其他 `EventLoop`。

### buffer

Connection-local buffer 结构。

职责：

- 提供读数据使用的 inbound buffer。
- 提供 pending write 使用的 outbound queue。
- 支持 in-loop 路径的零拷贝 packet view。
- 支持大 payload 的 chunk/block chain fallback。
- 支持 `writev` 友好的 outbound 布局。
- 通过包大小限制保护内存，并帮助 pool 分层。

关键大小配置：

- `MaxPacketSize`：单个完整 packet 最大允许大小，超过后视为协议违规，默认直接关闭连接。
- `MaxFrameSize`：codec 层 frame 最大大小，通常等于或小于 `MaxPacketSize`。
- `SmallPacketSize`：小包池化阈值，小于等于该值的 packet 优先使用 small buffer pool。
- `BlockSize`：buffer block 固定大小，例如 4KB、8KB 或 16KB，具体默认值后续由 benchmark 决定。

设置最大包大小可以避免恶意长度字段触发超大内存分配，也能让 buffer pool 更容易按大小分层，并让 backpressure 按 pending bytes 精确计算。超出 `MaxPacketSize` 的连接默认立即关闭；如果未来业务确实需要大包，应通过单独 listener/codec option 显式调高上限。

该设计借鉴 gnet 的 ring/linked buffer 和 CloudWeGo netpoll 的 nocopy buffer 思路，但具体实现需要针对自定义二进制游戏协议优化。

### pool

对象和 byte buffer 池化。

职责：

- 复用 read/write block。
- 在安全场景下复用 packet wrapper。
- 复用 command object。
- 降低 GC 压力。

模块命名为 `pool`，不叫 `memory`。第一版不应该宣称实现完整内存管理器。如果未来引入 slab、arena、NUMA-aware allocation，可以再增加更底层的 memory package。

### packet

网络 packet 抽象。

命名：

- `Frame`：codec 层的帧边界。
- `PacketView`：指向 connection inbound buffer 的零拷贝 view。
- `Packet`：稳定 packet 对象，可能由 pooled memory 支撑。
- `CmdID`：协议分发 key。第一版统一使用 `CmdID`，不使用 `MsgID` 或 `Opcode` 作为核心命名。

模块不能命名为 `package`，因为 `package` 是 Go 关键字，也会和 Go package 语义冲突。

生命周期规则：

```text
In-loop PacketView:
  zero-copy
  references Connection inbound buffer
  valid only during the current EventLoop callback cycle

Off-loop packet:
  copied into pooled buffer by default
  safe for worker goroutines
```

高级 retain/release 可以为未来版本预留，但第一版不作为普通 API 主路径。

### codec

协议字节解析和编码层。

职责：

- 将 stream bytes 切分为 frame。
- 解析 packet header 和 payload 边界。
- 编码 outbound frame。
- 持有 per-connection codec state。

推荐拆分：

- `FrameCodec`：处理粘包/半包 framing。
- `MessageCodec`：解析 `CmdID`、flags、sequence、payload metadata。

这种分层可以在未来支持 pomelo-like package/message 格式或自定义二进制格式，而不需要修改 `Reactor`、`EventLoop` 或 `Connection`。

### pipeline

Connection 事件和 packet 处理链。

职责：

- 处理连接生命周期事件。
- 处理 decode 后的 packet。
- 组合轻量 handler，例如 metrics、auth、rate limit、compression、user handler。

典型流程：

```text
Connection read bytes
   -> Codec decode Packet
   -> Pipeline
      -> metrics handler
      -> session/auth handler
      -> rate limit handler
      -> user handler
```

该模块借鉴 Netty `ChannelPipeline` 的核心思想，但第一版 API 要保持小而清晰。

### handler

最小 handler registry。

职责：

- 将 `CmdID` 映射到 handler。
- 为生成式 IDL handler 提供稳定扩展点。

第一版只预留接口，不实现 protobuf IDL 生成、网关路由、服务路由或业务分发策略。

未来 protobuf 或其他 IDL 生成器可以生成针对该模块的静态注册代码。

### session

挂载在 connection 上的轻量网络 session。

职责：

- 持有网络级 session ID 或 user data。
- 持有 connection binding metadata。
- 为上层提供扩展存储。

网络模块不定义 player uid、backend node id、service kind、scene id 或业务 route state。

### registry

可选全局 lookup registry。

职责：

- 存储 `key -> *SessionRef`。
- 允许上层将 uid/token/business session id 绑定到连接引用。
- 提供 compare-and-delete unbind 语义。

`SessionRef` 规则：

- 它是不可变快照。
- registry 存储 `*SessionRef`。
- 更新时发布新快照，而不是修改旧快照。
- lookup 结果只读。

初始字段：

```text
SessionRef
  Key
  EventLoopID
  ConnectionID
  Generation
  SessionVersion
  State
```

`Generation` 标识 connection 生命周期。它用于防止旧引用、旧 worker result、延迟 command 误操作一个复用了相同 connection slot 或 fd 的新连接。

Unbind 必须是条件删除：

```text
Unbind(key, connectionID, generation):
  delete only if the current ref still matches connectionID and generation
```

### scheduler

可选 off-loop 执行层。

职责：

- 在 `EventLoop` 外执行重 handler 或可能阻塞的 user handler。
- off-loop 分发前，默认将 packet payload 复制到 pooled buffer。
- 将执行结果提交回 owning `EventLoop`。

第一版不包含 ordered player executor 或 shard executor。这些属于上层应用层。

### timer

EventLoop-local timer 模块。

职责：

- 每个 `EventLoop` 使用一个 Linux `timerfd` 作为周期唤醒源。
- 每个 `EventLoop` 使用一个 `TimingWheel` 管理 timer。
- 支持 connection idle timeout、heartbeat timeout、handshake timeout、write timeout、connect timeout。

`timerfd` 和 `TimingWheel` 职责不同：

```text
timerfd      wakes EventLoop from epoll_wait at timer ticks
TimingWheel  stores and expires timer entries
```

heartbeat 和 idle check 应避免频繁 delete/insert timer。推荐模式：

```text
Connection.lastReadTick = loop.nowTick
Connection.lastWriteTick = loop.nowTick

TimingWheel runs periodic check entries.
When a check expires, compare nowTick with lastReadTick/lastWriteTick.
If not expired, reschedule the check.
If expired, close or notify.
```

第一版不引入单独的 precision timer queue。

### backpressure

分层流控模块。

层级：

- Connection 级 pending write bytes。
- EventLoop 级 total pending bytes 和 task backlog。
- Runtime 级 total memory 和 pending bytes。

默认行为：

- 超过 connection high watermark：标记 connection non-writable，并可选暂停读。
- 降到 low watermark 以下：恢复 writable。
- 超过 connection hard limit：关闭慢连接。
- 超过 event loop high watermark：减少新连接分配到该 loop，并限制 task submit。
- 超过 runtime hard limit：拒绝新连接，在允许场景下丢弃 best-effort write，并关闭慢连接。

参考思想：

- Netty `WriteBufferWaterMark` 和 writability changes。
- muduo high water mark callback。
- Redis client output buffer limits。
- nginx write throttling 和 busy buffer controls。

### observability

Metrics 和 logging hook。

日志规则：

- 普通 read/write/packet 热路径不打日志。
- 启动、关闭、listener/client error、严重 poller error、异常 connection state 可以打日志。
- 提供 `Logger` interface。
- 默认使用简单 stderr/std logger。
- benchmark 可使用 `NullLogger`。

Metrics 应该基于 hook，且开销低。

重要指标：

- 每个 loop 的活跃连接数。
- accepted 和 dialed connection 数量。
- read/write bytes。
- pending write bytes。
- EventLoop task queue length。
- timer lag。
- poll wait latency。
- decode errors。
- backpressure events。
- dropped packets。
- benchmark 中的 GC allocation 指标。

## 5. 数据流

### Server Accept Flow

```text
Listener
  -> Acceptor.accept4
  -> set accepted fd nonblocking
  -> EventLoopGroup.Pick
  -> EventLoop.Submit(RegisterConnection)
  -> EventLoop registers fd into Poller
  -> Connection becomes active
```

### Client Dial Flow

```text
Client.Dial
  -> Connector creates nonblocking fd
  -> EventLoop registers connect interest
  -> connect completes or times out
  -> EventLoop creates Connection
  -> Pipeline OnOpen
```

### Read Flow

```text
epoll readable
  -> EventLoop
  -> Connection.Read until EAGAIN or budget exhausted
  -> InboundBuffer append
  -> Codec decode frames
  -> PacketView created
  -> Pipeline OnPacket
  -> Handler or Scheduler
```

### Write Flow

```text
external Connection.Write
  -> always submit WriteCommand to owning EventLoop
  -> EventLoop invokes the unexported direct write path
  -> write/writev fast path
  -> enqueue leftover
  -> enable write event if needed

epoll writable (already on the owning EventLoop call graph)
  -> invoke the unexported direct flush path
  -> flush outbound queue
  -> disable write event when empty
  -> update backpressure state
```

External APIs never select a direct path by reading shared loop state. Only the EventLoop-owned I/O/command call graph may invoke direct methods.

### Off-Loop Handler Flow

```text
EventLoop decodes PacketView
  -> copy payload into pooled Packet
  -> Scheduler.Submit
  -> worker executes handler
  -> worker returns result command
  -> EventLoopGroup.Submit(eventLoopID, result command)
  -> owning EventLoop writes or closes Connection
```

## 6. 错误处理和关闭语义

推荐 close API：

- `Connection.Close`：异步关闭请求，任意 goroutine 可安全调用。
- `Connection.DrainClose(timeout)`：停止读，尝试在 timeout 内 flush pending writes，然后关闭。
- 内部 close-now 操作：仅 owning `EventLoop` 直接关闭 fd 和释放资源。

关闭流程：

```text
mark closing
disable read
optionally drain outbound queue
delete fd from epoll
close fd
remove from EventLoop connection table
unbind registry ref using key + connectionID + generation
release buffers and session
emit OnClose
```

## 7. Codec 和协议扩展性

codec 边界必须让未来协议变更成本足够低。

原则：

- `Codec` 不能直接访问 epoll、poller 或 event loop 内部。
- `Codec` 不能直接访问全局 session registry。
- `Connection` 持有 per-connection codec state。
- `FrameCodec` 处理 stream framing。
- `MessageCodec` 处理 message metadata parsing。
- `HandlerRegistry` 将解析后的 id 映射到 handler。

未来支持的 codec 类型：

- 自定义 length-field binary protocol。
- Pomelo-like package/message format。
- Protobuf envelope。

## 8. 参考项目和借鉴思想

### gnet

借鉴点：

- 多 event-loop Reactor 模型。
- connection 归属 event loop。
- 不使用 goroutine per connection。
- event loop 内轻量 callback。
- ring/linked/elastic buffer 思想。
- `writev` 友好的 outbound 处理。

### CloudWeGo netpoll

借鉴点：

- Poll 抽象。
- 多 poller。
- Nocopy reader/writer 概念。
- FD operator cache 思想。
- 异步 connection callback。

本设计的差异在于：将 connection ownership、session reference、backpressure 作为网络模块的一等概念。

### muduo

借鉴点：

- one loop per thread 原则。
- connection 固定归属一个 loop。
- 跨线程操作 queue 回 owning loop。
- timer queue 与 event loop 集成。

Go 版本使用 `EventLoopGroup`，而不是 `EventLoopThreadPool`；并使用 goroutine/eventfd/timerfd 集成，而不是 C++ thread/shared_ptr 模型。

### Netty

借鉴点：

- `EventLoopGroup` 命名和语义。
- Channel/connection 绑定到一个 event loop。
- Pipeline 链。
- Write watermark 和 writability change。

### nginx 和 Redis

借鉴点：

- event loop 热路径纪律。
- 慢客户端 output buffer 保护。
- 热路径最小工作量。
- 只在必要时执行 background/off-loop work。

## 9. 相比直接使用 gnet/netpoll/muduo 的改进方向

- 为 accepted 和 dialed connection 提供统一网络模块抽象。
- 显式定义 `Connection` ownership 和跨 goroutine command 规则。
- 内置可选 `SessionRef` 和 `Generation` 模型，用于安全的外部连接定位。
- 将分层背压作为一等设计。
- 使用 EventLoop-local `TimingWheel`，优化大量长连接 timer。
- 明确 packet 生命周期：in-loop 零拷贝，off-loop 安全处理。
- Codec 和 handler 边界为生成式协议 handler 预留，同时不把网络模块耦合到业务路由。
- 仅支持 Linux x86_64，使实现可以比跨平台库更简单、更激进。

## 10. 性能目标和验证

实现目标是达到 gnet/netpoll 级别 I/O 性能，并在自定义二进制游戏网关负载下取得更稳定的端到端表现。

Benchmark 分类：

- TCP echo / ping-pong。
- UDS echo。
- 百万 idle connections。
- Heartbeat 和 idle timeout scale。
- 慢消费者 backpressure。
- 大量 fanout writes。
- Client dial/connect throughput。
- Packet decode throughput。
- In-loop zero-copy packet handling and forwarding path。
- Off-loop scheduler path allocation cost。
- GC allocs/op 和 pause time。
- p50/p99/p999 latency。
- EventLoop timer lag 和 task backlog。

重要性能实现约束：

- 使用带 nonblock 和 cloexec 的 `accept4`。
- 根据 budget drain read until `EAGAIN`。
- 在有收益的场景下使用 `writev` 批量写。
- 避免普通热路径日志。
- 避免 reflection 和不必要的 interface dispatch 进入 packet 热路径。
- 避免将 `*Connection` 暴露给 worker goroutine 直接修改。
- 保持 packet view 短生命周期，并尽量 stack-friendly。
- metrics hook 必须低开销且可 benchmark。

## 11. 激进性能实现策略

第一版实现需要吸收 gnet 和 CloudWeGo netpoll 的底层性能优化方法，但不照搬它们的上层 API 和业务生命周期模型。以下策略进入第一版实现纪律。

### EventLoop 本地热状态

- 使用 EventLoop 本地连接表、buffer 池和 command 池。
- IDL 生成的路由表是只读静态表，可以全局共享，不参与锁竞争。
- EventLoop-local 优化针对连接表、连接对象池、读写 buffer、command 对象等热路径可变状态。
- 每个 EventLoop 使用独立 read buffer 和对象池，降低 GC 压力和跨 P/跨 goroutine 竞争。

### 读写路径

- 入队前优先直接写：outbound queue 为空时先尝试 `write/writev`，写不完才进入队列。
- outbound queue 非空时，新写入只能追加到 queue，不能绕过旧数据直接写，保证同一连接写入顺序。
- 使用基于 `writev` 的出站批量 flush，减少 syscall 次数，并支持 header/body 分离发送。
- 写事件按需开启：默认只监听 read，只有 outbound queue 非空时 enable write，flush 完后 disable write。
- 读事件使用预算控制：ET 模式下可以 drain until `EAGAIN`，但必须有 `ReadBudget`、`MaxBytesPerRead` 或 `MaxPacketsPerRead`，避免单连接饿死同 loop 其他连接。
- epoll 返回事件后批量处理，配合 I/O、task、timer 的处理预算，避免某一类事件长期占用 loop。

### Packet 和编码

- 使用 `PacketView` 入站零拷贝路径，payload 默认引用 inbound buffer，不在 in-loop 路径复制。
- 提供 `Writer Alloc/Flush` 直接编码 API，让业务编码可以直接写入 outbound buffer，减少临时 `[]byte` 分配。
- off-loop 分发仍默认复制到 pooled buffer，避免 worker 持有已复用的 inbound buffer。

### Poller 和唤醒

- 使用 poll attachment 避免全局查找，将 poll event 直接关联到 connection slot/attachment，减少 fd 到连接对象的查找成本。
- 使用 `eventfd` 跨线程唤醒合并：只在 task queue 从空变非空等必要状态变化时写 eventfd，减少无效 wakeup。
- `TaskQueue` 是 MPSC/single-consumer 的环形队列；`Drain` 不得并发或重入。`Push` 在容量充足时为 O(1)，仅在满时按 2 倍扩容并按 FIFO 逻辑顺序复制一次，因此 amortized O(1)；有界 `Drain` 不搬移未执行 tail，只在锁内复制本批到可复用 batch 并清空 ring source slots，锁外执行。
- `Drain(max)` 返回 `(executed, remaining)`，其中 `remaining` 必须在持锁移除当前 batch 的同一个线性化快照内精确表示队列是否仍有任务。`Push` 只在精确的 empty-to-non-empty 转换返回 wakeup 信号。
- eventfd readiness 后使用有界 batch drain。若 `remaining=true`，下一轮不得直接进入 blocking `epoll_wait`，必须继续处理后续 task batch；每个 batch 之间仍要给 non-blocking I/O poll 和 timer 推进公平机会，避免 task backlog 饿死 I/O/timer。
- EventLoop task panic 是 fatal。普通 task 热路径不得逐 task recover，也不承诺继续执行已取出 batch 的剩余任务；`Drain` 已移除的未执行 batch tail 会被丢弃。Task 8 的 loop goroutine 只允许在最顶层 `defer/recover`，用于记录 fatal/panic value 并触发整个 Reactor shutdown，随后该 loop 必须终止，绝不恢复事件循环。
- `timerfd` 独立驱动定时事件：heartbeat、idle timeout、connect timeout 都由 timerfd 唤醒 EventLoop 后推进 TimingWheel 处理，不受 eventfd 合并影响。

### Timer

- TimingWheel 禁止全量扫描，通过 bucket/tick 推进到期任务，避免百万连接下 timer tick 扫描所有连接。
- heartbeat 和 idle 检查使用 `lastReadTick/lastWriteTick + 延迟检查`，避免每次收包都 delete/insert timer。

### 热路径实现纪律

- read/write/decode/dispatch 默认不分配、不格式化日志、不执行反射。
- syscall 错误处理走快路径，优先直接判断 `EAGAIN`、`EINTR`、`ECONNRESET`、`EPIPE` 等常见错误，避免热路径频繁 `fmt.Errorf` 或包装错误。
- 热路径避免 `defer`，尤其是 read loop、write flush loop、decode loop。
- EventLoop 被唤醒后批量执行 command，但必须受 `MaxTasksPerTick` 或时间预算限制，避免 task 抢占 I/O；bounded drain 返回仍有任务时继续下一批，并在批次间执行 non-blocking I/O/timer 公平检查，不得因 eventfd counter 已被清空而直接阻塞等待。
- 默认不将 `*Connection` 暴露给 worker goroutine 直接修改。

### 可配置和预留

- ET/LT 模式可配置。LT 更稳，ET 性能潜力更高但要求严格 drain 和正确 pending queue 管理。
- CPU affinity / NUMA affinity 预留配置入口，第一版可以先实现基础 CPU 绑定，完整 NUMA 策略后续再评估。
- `sendfile/splice`、`TCP_CORK/MSG_MORE`、busy polling、UDP 通用支持、过度通用 codec 框架不进入第一版主路径，后续按业务和 benchmark 决定。
- `io_uring` 仅作为长期预留方向，不进入第一版实现。

## 12. 热路径薄抽象原则

第一版实现必须优先建立高性能基线。抽象要服务边界清晰，但不能让默认热路径为可选能力付费。

### 默认路径

- 默认路径是 `EventLoop -> Codec -> Handler`，不强制经过复杂动态 pipeline。
- `Pipeline` 第一版保持静态、轻量，只覆盖 `OnOpen`、`OnPacket`、`OnClose`、`OnError` 等基础事件。
- `HandlerRegistry` 优先支持 IDL 生成的只读 handler table，目标是一次数组查表和一次函数调用。
- `SessionRegistry` 不进入普通 read/write/packet 热路径，仅在上层需要外部定位连接时使用。
- `Scheduler` 默认不介入 in-loop packet，只有 handler 明确声明 off-loop 时才复制 packet 并投递。
- `Observability` 默认关闭或接近零成本，关闭时不得构造 label、字符串、map 或日志对象。
- `NetworkModule` 生命周期只影响启动和关闭路径，不参与 read/write/poll 热路径。

### 抽象约束

- 不实现完整 Netty 风格动态 handler linked list。
- 不在 packet dispatch 热路径使用反射。
- 不在 handler 查找热路径使用字符串 map。
- 不在默认 codec 路径追求过度通用，第一版默认 codec 优先服务固定二进制协议。
- 高级扩展能力必须通过 option 或显式 API 打开，默认路径不承担额外分支和分配。

### 性能演进路线

后续实现按 benchmark 和 pprof 驱动迭代：

```text
1. 建立最小 epoll echo baseline
2. 加 Connection，测连接对象开销
3. 加 Buffer，测 allocs/op 和 copy 成本
4. 加 Codec，测 decode path
5. 加 Handler table，测 dispatch path
6. 加轻量 Pipeline，测额外函数调用成本
7. 加 Backpressure，测 write path 成本
8. 加 TimingWheel，测 idle connection 成本
9. 加 Scheduler，测 off-loop 成本
10. 对比 gnet/netpoll benchmark
```

profile 时重点对照 gnet 和 CloudWeGo netpoll 的实现细节：connection write path、ring/elastic buffer、eventloop polling loop、load balancer、writev handling、LinkBuffer、FDOperator、Reader/Writer、connection reactor。每次只吸收能解决明确瓶颈的细节，避免一次性搬入大量复杂度。

## 13. 第一版不包含

- 完整 app framework。
- 进程信号管理。
- 完整 graceful hot restart 编排。
- Backend node pools。
- Gateway business route table。
- Player uid 语义进入 core network module。
- Ordered player executor 或 shard executor。
- 服务发现。
- Protobuf IDL 生成。
- TLS 实现。
- WebSocket 实现。
- KCP 实现。
- 非 Linux 平台。
