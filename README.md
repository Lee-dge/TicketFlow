# TicketFlow · 限量活动抢票与异步出票

基于 Spring Boot、gRPC、MySQL、Redis 和 Kafka 的限量抢票服务。活动 1 有 1000 张票，活动 2 有 100 张票，每位用户每场限领一张。HTTP 202 表示库存已预留，拿到票码以查询结果 CONFIRMED 为准。

[性能与故障恢复记录](实测记录.md) · [验收脚本](tools/verify.ps1) · [gRPC 接口](src/main/proto/ticket.proto)

**单机 Docker 实测**　32 线程争抢 1,000 张票，2,000 次请求中 1,000 次成功预留、1,000 次售罄。MySQL 核对得到 1,000 位买家和 1,000 个不同票码。Kafka 停机期间订单保留为 PENDING，恢复后自动出票。

~~~mermaid
flowchart LR
  A[HTTP 客户端] --> B[Gateway]
  B -->|详情缓存与用户限流| R[(Redis)]
  B -->|详情回源和查单| M[(MySQL)]
  B -->|gRPC| C[Worker]
  C -->|预留库存、订单、Outbox| M
  M -->|轮询待发记录| P[Worker 发布任务]
  P --> K[Kafka]
  K --> F[Worker 出票消费者]
  F -->|更新票码| M
~~~

## 先跑本地演示

在项目根目录使用 JDK 21 或以上、Maven 3.9。首次构建需要访问 Maven Central。建议使用 x86-64 环境。IDEA 可直接打开 pom.xml，等待 Maven 同步后先执行 compile 生成 gRPC 类。

```powershell
mvn test
mvn package
java -jar target/ticketflow-1.0.jar --spring.profiles.active=demo
```

也可直接运行交付包旁的独立 jar，跳过构建。默认 demo 在一个 JVM 内启动 HTTP 8080 与 gRPC 9090，使用 H2 内存库，重启即重置。保留真实 gRPC 调用、数据库事务和定时扫描，跳过 Redis，直接在本地调用出票逻辑。请在可信本机环境演示。

另开 PowerShell 窗口执行以下命令。

```powershell
$base = "http://127.0.0.1:8080"
Invoke-RestMethod "$base/events/1"
$r = Invoke-RestMethod -Method Post "$base/events/1/orders?buyer=42"
Start-Sleep -Seconds 1
Invoke-RestMethod "$base/orders/$($r.orderId)"
```

再次提交相同用户和活动，应返回同一订单号。活动详情只缓存标题。不存在的详情或订单返回 404，下单时活动不存在或售罄返回 409，参数非正返回 400，限流或并发满返回 429。遇到 503 或请求超时，应退避后使用相同 buyer 重试，首次请求可能已经提交。

## 完整环境

停止本地演示，使用支持 Linux 容器的 Docker Compose。在项目根目录执行以下命令。首次拉取镜像和构建需要网络，等待 worker 与 gateway 均打印 Started 后再调用上面的接口。

```powershell
docker compose up -d --build
docker compose ps
docker compose logs -f worker gateway
```

Ctrl+C 退出日志。用以下命令核对数据并停止服务。默认保留数据卷。若需全新实验，可使用另一个 Compose 项目名，例如在每条 compose 命令中加入 -p ticketflow2。MySQL 初始化脚本只在新卷首次启动时执行。

```powershell
Get-Content tools/check.sql | docker compose exec -T mysql mysql -utickets -pdemo-pass tickets
docker compose down
```

## 请求经过哪些组件

```text
HTTP → Gateway ┬─ GET /events/{id} → Redis → MySQL
               ├─ GET /orders/{id} → MySQL
               └─ POST → Semaphore → Redis Lua → gRPC → Worker
                                                       ↓
                                    MySQL 订单 + 扣库存 + Outbox
                                                       ↓
                                    批量发送 → Kafka → 条件更新票码
```

两个 Spring Boot 进程共用一套代码和一个数据库。gateway 负责 HTTP 和读查询，worker 独占写逻辑。Inventory 接口定义见 src/main/proto/ticket.proto。kafka-init 仅初始化消息卷目录的所有权，正常完成后显示 Exited (0)，Kafka 以非 root 用户运行。

* **防重与防超卖**。先插入 PENDING 订单，用 (event_id,buyer) 唯一索引处理重复请求。冲突时在失败事务退出后查原订单，因此售罄后重试也能拿到原单。按主键执行带 remaining > 0 条件的扣减，影响行数为零则抛异常，整个事务回滚。
* **异步出票**。同事务写 Outbox，单个调度器每轮最多取 100 条，先发起整批异步发送，收到全部确认后批量删除。发送后宕机可能导致重复投递。按订单号分区，6 分区配 3 个消费者线程。只允许 PENDING 更新为 CONFIRMED，票码与状态一起写入。可重试消费异常持续重试，可能阻塞对应分区。
* **热点查询**。Redis Cache Aside，正缓存 300～359 秒，空结果 10 秒。64 个进程内分段锁配合二次检查，减少同一实例重复回源。库存不走详情缓存。Redis 连接失败时详情可回源，写入限流依赖异常时返回 503。
* **负载保护**。单网关最多 96 个在途下单请求，按用户用 Lua 原子计数，从首次请求起 1 秒内放行 5 次。复用 gRPC 通道，单次调用期限 2 秒。每进程连接池上限 24。这些参数是实验起点。

## 可复现实验

### 一键验收完整链路

需要 PowerShell 7 和 JDK 21+。请先释放 8080 端口。以下方式用本地 Maven 构建的 JAR 打包运行镜像，避免在容器中重复下载 Maven 依赖。使用独立项目名和全新数据卷，复测时更换项目名。脚本会重建测试网关、消耗测试库存。可选参数 -Recovery 会短暂停止并重启该项目的 Kafka，勿在共享环境执行。

~~~powershell
mvn package
$name = "tfbench2"
docker compose -p $name -f compose.yaml -f compose.runtime.yaml build
docker compose -p $name up -d --no-build worker redis
./tools/verify.ps1 -Project $name -Recovery
docker compose -p $name down
~~~

启动正常演示可使用 `docker compose -f compose.yaml -f compose.runtime.yaml up -d --build`。两个 Java 服务均从同一份 target/ticketflow-1.0.jar 构建，修改源码后需重新执行 mvn package。

### 分项压测

使用 JDK 直接运行 tools/Load.java。先预热 20 次查询，再按固定线程数发请求。吞吐包括所有响应，延迟包含错误和超时。状态 0 表示传输失败。distinctReceipts 按返回的订单号去重。

```powershell
java tools/Load.java read 5000 32
java tools/Load.java buy 2000 32 10000
java tools/Load.java repeat 100 16 50000
```

1. **缓存对照**。在完整版执行下列命令。每次重建后等待网关启动，保持数据、机器与并发相同，各跑三轮取中位数。用前后 catalogSqlReads 差值计算每千次请求的回源次数。仅在无其他流量且均为 200 时比较。单机 Redis 网络开销可能抵消索引点查收益。
2. **写入压测**。每轮使用新环境，分别尝试 16、32、64、128 线程。记录 202、409、429、503、不同订单号数、P95 和 P99。等待出票完成后运行 check.sql，核对 initial_stock 为 1000 和 100，reserved 与 buyers、confirmed 相等，unpublished 为 0。售罄后重复同一个成功用户仍可获得原单。若要测 repeat，请用有余票的场次或已成功的用户。
3. **故障恢复**。在有余票时执行 docker compose stop kafka，提交新订单并查询 PENDING，检查 outbox。执行 docker compose start kafka，等待生产者恢复与消费者重连，确认订单出票且待发送记录清空。

```powershell
$env:CATALOG_CACHE="false"
docker compose up -d --no-deps --force-recreate gateway
# 等待启动，执行 read 实验
$env:CATALOG_CACHE="true"
docker compose up -d --no-deps --force-recreate gateway
# 等待启动，再次执行 read 实验
```

## 面试时应说明的边界

Kafka 只削平出票阶段的峰值。单场次库存行仍会串行竞争，售罄请求仍需访问数据库。下一步可先观察锁等待和连接池排队，再评估售罄标记、分桶库存或排队准入。多 worker 会重复扫描同一批消息，扩容前应增加带租约的任务认领。单节点 Kafka、副本数 1，不能承诺节点故障零丢失。Redis 淘汰限流键可能提前重置窗口。

该项目仅用于学习。buyer 由请求传入，未实现身份校验和票码访问控制。示例密码、明文内部通信和统计接口仅适合隔离开发环境。不要公开部署或用于真实售票。
