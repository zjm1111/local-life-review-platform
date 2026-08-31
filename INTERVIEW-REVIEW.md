# 高并发本地生活点评平台：后端面试复习资料

> 目标：这不是 Kafka、Redis 或 Java 的百科全书，而是一份“基于本项目真实代码”的面试作战手册。先背第 2、3、5、6 节，再按岗位补齐后续专题。
>
> **实现边界**：本项目商户详情在线查询使用 Cache Aside、缓存空值与逻辑过期异步重建；互斥锁既用于冷缓存回源，也用于保证热点过期后只有一个线程异步重建。秒杀消费使用用户-券粒度 Redisson 锁降低竞争，数据库约束才是最终正确性保障。

## 1. 项目全貌

### 1.1 一句话介绍

仿大众点评的本地生活服务平台，使用 Spring Boot、MySQL、Redis 和 Kafka 实现登录、商户查询、GEO 附近商户、笔记互动、关注 Feed 和优惠券秒杀；重点处理缓存穿透、秒杀超卖、重复下单、异步削峰与消息可靠投递。

### 1.2 技术栈与职责

| 组件 | 在项目中的职责 | 面试关键词 |
| --- | --- | --- |
| Spring Boot | Web、依赖注入、事务、定时任务、Kafka Listener | IoC、AOP、事务传播、线程池 |
| MyBatis-Plus + MySQL | 商户、券、订单等持久化 | 索引、MVCC、事务、条件更新 |
| Redis | 缓存、验证码、GEO、秒杀预扣、限流、Outbox | 单线程原子性、Lua、TTL、持久化 |
| Redisson | 用户维度分布式锁 | 可重入、看门狗、主从一致性 |
| Kafka | 秒杀订单削峰、消费组、重试、DLT | 分区、offset、lag、至少一次 |
| Prometheus/Actuator | 秒杀指标暴露 | 可观测性、告警、容量规划 |

### 1.3 你要能画出的核心链路

```text
客户端秒杀请求
  -> Redis 限流 Lua（用户、券双桶）
  -> Redis 秒杀 Lua（验库存 + 一人一单 + 预扣）
  -> Redis Outbox Hash + ZSet（同一 Lua 内写入）
  -> 定时投递器领取记录（租约）
  -> Kafka seckill.voucher-order（6 partitions）
  -> 同消费组的 @KafkaListener（默认 4 concurrency）
  -> Redisson 用户锁 + MySQL 事务落库
  -> 成功提交 offset；失败重试 3 次 -> DLT -> 必要时 Lua 补偿
```

### 1.4 60 秒自我介绍话术

> 我做了一个仿大众点评的本地生活项目，核心难点集中在秒杀和缓存。商户查询采用 Cache Aside，利用缓存空值处理穿透，并对热点缓存使用逻辑过期异步重建。秒杀入口使用 Lua 在 Redis 中原子完成库存预扣和一人一单校验；订单不直接落 MySQL，而是先写 Redis Outbox，再由投递器可靠发送到 Kafka。Kafka 通过分区和消费者组削峰，消费者最终使用 Redisson 用户-券锁、数据库条件扣减和唯一索引完成落库。整条链路是至少一次投递语义，允许消息重复，由订单幂等保证最终只创建一笔订单；连续失败进入 DLT，并对未落库订单进行库存与资格补偿。

### 1.5 3 分钟展开顺序

1. 业务能力：登录、商户、GEO、Feed、秒杀。
2. 先说“为什么数据库不能扛秒杀入口”：流量尖峰、行锁竞争、同步落库慢。
3. 说 Lua 入口原子性；再说为什么 Redis 和 Kafka 之间需要 Outbox。
4. 说 Kafka 消费、重试、DLT、幂等和补偿。
5. 主动说明取舍：这是**至少一次 + 最终一致性**，不是分布式强事务。

---

## 2. 秒杀链路：必须讲透

### 2.1 为什么不能直接 `select stock` 再 `update stock`？

并发事务都可能读到同一个库存值，随后都通过判断，造成超卖。正确的数据库兜底是单条条件更新：

```sql
UPDATE tb_seckill_voucher
SET stock = stock - 1
WHERE voucher_id = ? AND stock > 0;
```

受影响行数为 1 才表示扣减成功。它把“判断 + 扣减”交给数据库原子执行，避免读写之间的竞争窗口。

### 2.2 Redis Lua 为什么能防超卖和重复下单？

`seckill.lua` 在 Redis 服务端顺序执行，依次完成：

1. 判断 `seckill:stock:{voucherId}` 是否大于 0；
2. 判断用户是否已在 `seckill:order:{voucherId}` 集合中；
3. `INCRBY -1` 预扣库存；
4. `SADD` 写入购买资格；
5. 写 Redis Outbox。

Lua 把这几步放到一个不可被其他命令插入的执行单元中，避免了多次网络往返与命令交叉执行。注意：Redis 的原子性来自其命令执行模型；Lua 脚本应短小，不能做阻塞 I/O 或长循环，否则会阻塞整个 Redis。

### 2.3 Redis 预扣与 MySQL 扣减为什么要同时存在？

- Redis 负责入口高吞吐拦截和快速失败，保护数据库。
- MySQL 条件扣减是最终持久化兜底，不能只相信缓存。
- 两者不是强一致事务，因此要有消息可靠投递、订单幂等和失败补偿。

### 2.4 一人一单如何保证？

分三层说明即可：

1. **入口层**：Lua 使用 Redis Set 记录已下单用户，拦截大多数重复请求。
2. **消费层**：Redisson 以 `lock:order:{userId}:{voucherId}` 加锁，降低同一用户同券在多实例下的并发重复处理，不阻塞其购买其他券。
3. **数据库层**：`(user_id, voucher_id)` 唯一索引是最终事实来源；即使重复消息、重复请求或锁异常，也不能插入两笔订单。

不要说“Redisson 锁保证绝不重复”。锁可能失效、客户端可能宕机、消息可能重复，唯一索引才是最终防线。

### 2.5 Redisson 锁和 Redis `SETNX` 锁的区别？

- 本项目缓存重建使用 `SET key value NX EX` 加锁，并用 Lua 比较 owner 后删除，避免 A 过期后误删 B 的锁。
- 秒杀订单落库使用用户-券粒度 Redisson `RLock`，用于降低多实例下重复消息同时执行“查重、扣库存、插单”的竞争；最终一人一单仍由唯一索引保障。
- 本项目调用 `tryLock(0, 30, TimeUnit.SECONDS)` 显式指定 30 秒租约，此时不启用 watchdog；业务执行超过租约仍有锁过期风险，因此事务必须短，且数据库约束不可省略。

### 2.6 补偿什么时候发生？

Kafka 消费最终失败且订单尚未成功落库时，`seckill_compensate.lua` 通过 `SREM` 是否成功判断该用户资格是否还存在；只有成功删除资格才 `INCRBY` 归还库存。因此补偿是幂等的：同一订单重复执行补偿不会反复加库存。

数据库库存已耗尽属于特殊分支：消费者会将 Redis 库存置 0 并进入 DLT，但不再把 Redis 库存回补为正，避免 Redis 与数据库库存进一步偏离。

### 2.7 高频追问

**问：Lua 执行时 Redis 宕机怎么办？**  
答：入口请求失败，不应向用户返回下单成功。生产要开启 AOF、主从复制和 Sentinel/Cluster；对已成功返回但未落库的订单，Outbox 与 Kafka 消费链路负责后续恢复。

**问：Redis 预扣成功、Kafka 永久不可用怎么办？**  
答：Outbox 记录持续保留并按租约重试；需要监控 Outbox 待投递量并告警。若超过业务可接受时间，应人工或自动化处理，不应静默吞掉。

**问：补偿与消费者重试并发会不会重复下单？**  
答：补偿只应在重试耗尽后进行；消费侧订单 ID 检查和唯一索引保证重复消费不会重复落库。补偿脚本利用 `SREM` 的返回值保证只补一次。

**问：库存一致性是强一致还是最终一致？**  
答：Redis 与 MySQL 之间是最终一致；单一 Redis 脚本和单条数据库条件扣减各自原子，但跨 Redis、Kafka、MySQL 不存在一个共同 ACID 事务。

---

## 3. Kafka：本项目最高频专题

### 3.1 Kafka 基础概念速答

| 概念 | 回答 |
| --- | --- |
| Broker | Kafka 服务节点，存储 Topic 分区副本并提供读写服务。 |
| Topic | 一类逻辑消息流，例如 `seckill.voucher-order`。 |
| Partition | Topic 的有序分片；顺序只保证在**同一分区内**。 |
| Offset | 分区内消息的递增位置，不是全局唯一 ID。 |
| Consumer Group | 一组协作消费同一 Topic 的消费者；同一组内一个分区同一时刻只分配给一个消费者。 |
| Lag | 最新 offset 与已提交 offset 的差，代表消费积压。 |
| Replication | 分区多副本提高故障容忍；本地 Compose 为单节点，副本数只能为 1。 |

### 3.2 为什么将 Redis Stream 替换为 Kafka？

> Redis Stream 适合轻量队列，接入成本低；但在秒杀大堆积下消息主要占 Redis 内存，会与缓存、库存、限流竞争资源。Kafka 的日志存储面向磁盘、分区扩展和消费组能力更强，更适合突发流量缓冲、长期保留及 lag 监控。

Kafka **不能自动消灭堆积**。积压出现时需要：定位瓶颈、增加分区和消费者、优化下游 MySQL/批处理、设置保留时间与告警。消费者数超过分区数不会提高同一消费组的并行度。

### 3.3 当前项目的 Topic 与并发设计

- 主 Topic：`seckill.voucher-order`；DLT：`seckill.voucher-order.DLT`。
- 默认主、死信 Topic 都是 6 分区，消费者并发数是 4。
- 生产消息 key 为 `voucherId`，所以同券订单倾向进入同一分区，获得同券局部有序。

**刁钻追问：爆款券会不会热点？**  
会。一张爆款券的所有订单可能集中到一个分区，吞吐上限受单消费者限制。这是“局部顺序”和“负载均衡”的取舍。本项目正确性已经由数据库条件扣减和幂等保障；若业务不要求同券顺序，可以改以 `orderId` 或 `userId` 做 key 分散热点，并压测验证。

### 3.4 为什么 Redis 与 Kafka 之间要 Outbox？

错误做法：Lua 预扣 Redis 成功后，Java 直接 `send` Kafka。若进程在二者之间宕机，会出现库存已扣但订单消息丢失。

本项目做法：Lua 在库存预扣成功时，同步写入：

- `seckill:outbox:order:{orderId}`：Hash，保存订单内容；
- `seckill:outbox:pending`：ZSet，保存待投递订单及下次可领取时间。

投递器用 Lua 将到期记录的 score 改为“当前时间 + 租约”，获得投递权；Kafka Broker 确认成功后才删除 Hash 和 ZSet 元素。失败不删除，租约到期后可以再次领取。

### 3.5 该方案的投递语义是什么？

是**至少一次（at-least-once）**：

- Kafka 已写入，但应用在删 Outbox 前宕机：重启后会再次发，产生重复消息；
- 因此消费端必须幂等，项目通过订单 ID 查询和用户-券唯一索引实现；
- 它不是端到端 exactly-once。Kafka Producer 幂等只解决特定 producer 重试产生的重复，不自动解决 Redis、Kafka、MySQL 三方一致性。

### 3.6 消费、提交 offset、重试与 DLT

当前容器设置 `AckMode.RECORD`：监听方法正常返回，框架才提交该条消息 offset。监听抛异常时，`SeekToCurrentErrorHandler` 将该 offset 重新投递，固定退避 1 秒、最大 3 次尝试；耗尽后调用自定义 Recoverer：必要时补偿 Redis，再将原消息投递到 DLT。

**为什么 DLT 分区数不小于原 Topic？**  
若死信消息要保留原分区映射和顺序，DLT 至少需要相同的分区数。项目两者均为 6。

**DLT 是终点吗？**  
不是。它是隔离毒消息、防止阻塞主消费的手段。生产中要有 DLT 监控、定位原因、修复后人工或工具化重放；盲目自动重放会造成无限失败循环。

### 3.7 Kafka 高难追问

**问：`acks=all` 是什么？**  
答：leader 收到消息并等待 ISR 中满足要求的副本确认后再响应，可靠性高于 `acks=0/1`，但延迟更高；实际可靠性还与 `min.insync.replicas`、副本数和异常处理有关。本地单节点演示环境无法提供多副本容灾。

**问：消费组发生 Rebalance 会怎样？**  
答：分区会暂停并重新分配，处理中的消息可能被再次消费，所以消费者必须幂等；避免监听方法执行过久超过 `max.poll.interval.ms`，避免频繁扩缩容。

**问：如何排查 lag 持续上涨？**  
答：先确认生产峰值和分区分布，再看消费者实例存活、Rebalance、单条处理耗时、DB 锁等待/慢 SQL、失败重试、热点分区。根据瓶颈选择增加消费者/分区、缩短处理、优化 SQL 或限流，而不是只盲目扩容。

**问：为什么不直接用 Kafka 事务？**  
答：Kafka 事务可协调 Kafka 内部的“读-处理-写”及 offset 提交，但不能把 Redis Lua 和 MySQL 一并纳入同一个全局事务。本项目跨系统一致性依赖 Outbox、幂等和补偿；若将来以 MySQL 为权威事件源，可演进为数据库 Transactional Outbox + CDC。

---

## 4. Redis 与缓存专题

### 4.1 Cache Aside 的正确表述

读：先查缓存，未命中再查数据库并回填。写：先更新数据库，再删除缓存。删除而不是直接更新缓存，能避免复杂的多字段、并发写入和序列化一致性问题。

**问：为什么不是删缓存再更新数据库？**  
答：若删缓存后，另一个读请求在数据库更新前读到旧数据并回填缓存，旧值会长期存在至 TTL 到期。先更新库再删缓存，窗口仍存在但更小；高一致性场景可结合消息队列、binlog 订阅、延迟双删或版本号。

### 4.2 三大缓存问题

| 问题 | 成因 | 本项目/可选方案 |
| --- | --- | --- |
| 穿透 | 请求不存在的数据，缓存与 DB 都没有 | 缓存空字符串，短 TTL；生产还可用布隆过滤器 |
| 击穿 | 热点 key 同时失效，大量请求打 DB | 逻辑过期返回旧值并异步重建；互斥锁保证只有一个线程重建 |
| 雪崩 | 大量 key 同时失效或 Redis 故障 | TTL 加随机抖动；Redis 高可用、限流、降级 |

### 4.3 逻辑过期 vs 互斥锁

| 维度 | 互斥锁重建 | 逻辑过期 + 异步重建 |
| --- | --- | --- |
| 过期时用户体验 | 未获取锁的请求等待或重试 | 返回旧值，通常低延迟 |
| 一致性 | 重建前可能短暂等待，较新 | 可接受短暂旧数据 |
| 适用场景 | 一致性更敏感、可等待 | 热点读多写少、允许旧数据 |

逻辑过期不是 Redis 原生 TTL：Redis key 不过期，value 内包含业务过期时间；第一个发现过期的线程抢锁后异步刷新，其余请求继续返回旧值。

### 4.4 Redis 常问基础

- **Redis 单线程吗？** 命令执行核心是单线程事件循环，网络 I/O 和持久化在版本/实现中可多线程；不要简单说“Redis 完全单线程”。
- **为什么快？** 内存访问、IO 多路复用、数据结构高效、避免频繁线程切换。
- **RDB 与 AOF？** RDB 是某时刻快照，恢复快、可能丢最后一次快照后的数据；AOF 记录写命令，数据更完整、文件更大、恢复更慢。生产常组合使用。
- **缓存淘汰？** 由 `maxmemory-policy` 决定，如 allkeys-lru、volatile-ttl、noeviction；秒杀关键状态要评估内存上限和淘汰风险。
- **大 key / 热 key？** 大 key 造成网络、阻塞、迁移问题；热 key 造成单点热点，可拆分、增加本地缓存、读副本或限流。

### 4.5 GEO 附近商户

项目把商户坐标写入 Redis GEO，使用 `GEOSEARCH` 按中心点和 5km 半径取回带距离的商户 ID；随后用 MySQL `ORDER BY FIELD(id, ...)` 保持 Redis 返回的距离顺序并补全详情。

追问：GEO 底层使用 GeoHash 编码并借助有序集合按分值组织，适合附近检索；它不适合复杂多边形、精确 GIS 或多条件空间分析，那些场景选 Elasticsearch/PostGIS。

### 4.6 双维令牌桶限流

秒杀入口先执行 `rate-limit.lua`，同时限制用户维度和券维度：用户桶防止单用户或脚本刷接口，券桶限制某张券的整体入口速率，保护 Redis、Kafka 和 MySQL。令牌桶按时间补充 token，允许短时突发但限制长期平均速率。

**令牌桶、漏桶、固定窗口的区别？**  
固定窗口实现简单但临界点可能出现双倍突发；滑动窗口更平滑但成本更高；令牌桶允许一定突发，适合用户请求限流；漏桶以恒定速度出队，更像流量整形。选择令牌桶是因为秒杀允许短时正常突发，但需要限制持续刷请求。

### 4.7 Redis IdWorker

分布式环境中单库自增 ID 会成为协调点，也不便于分库分表。项目 IdWorker 通常由时间戳高位与 Redis 自增序列低位组成：趋势递增、全局唯一、可按日期分段计数。它不是严格全局有序；时钟回拨、序列溢出和 Redis 可用性是需要考虑的边界。订单唯一性仍由数据库主键/唯一约束保证，不能只信 ID 生成器。

---

## 5. MySQL、事务与幂等专题

### 5.1 索引如何回答

- `tb_voucher_order` 的 `(user_id, voucher_id)` 唯一索引既是业务约束，也是查询同一用户同券订单的联合索引。
- 联合索引遵守最左前缀；`where user_id=? and voucher_id=?` 能充分利用。
- 不要为低区分度字段盲建索引；索引会增加写放大、占用空间，并影响更新。

### 5.2 MVCC 与隔离级别

InnoDB 的 MVCC 通过 undo log、Read View 和版本链使普通一致性读避免大量加锁。常见隔离级别：读未提交、读已提交、可重复读、串行化；MySQL InnoDB 默认可重复读。快照读与当前读不同，`UPDATE ... WHERE stock > 0` 属于当前读并会加锁。

### 5.3 事务为何放在单独的 Service？

Spring `@Transactional` 基于代理 AOP。同类内部方法调用绕过代理，事务注解可能不生效；项目将订单落库拆到 `VoucherOrderTransactionalService`，由 Kafka Consumer 调用其 Spring Bean，保证事务拦截生效。

### 5.4 当前订单事务的改进点（主动说更显成熟）

当前逻辑先检查订单/用户券记录，再条件扣减库存、插入订单。唯一索引是最终兜底。生产中要特别避免“库存已经扣减，插入因唯一冲突失败，但异常被吞掉导致事务仍提交”的风险：应确保异常触发回滚，或调整为更清晰的原子写入顺序和补偿策略，并通过并发压测验证。

这不是否定项目，而是展示你理解“唯一索引 + 事务回滚”的边界。

### 5.5 常见事务追问

**问：事务失效的原因？**  
答：同类自调用、方法非 public、Bean 未被 Spring 管理、异常被捕获不再抛出/不标记 rollback、默认只对 RuntimeException/Error 回滚、异步线程不在原事务上下文。

**问：为什么不用悲观锁锁库存行？**  
答：`select ... for update` 在爆款库存下会产生长时间锁等待和吞吐下降；条件更新更短、更适合高并发扣减。仍需基于业务压测评估。

---

## 6. Java / Spring 高难知识清单

### 6.1 JVM

- JVM 内存：堆（对象）、虚拟机栈（栈帧/局部变量）、元空间（类元数据）、程序计数器、本地方法栈。
- 常见 OOM：堆内存泄漏、元空间类加载过多、直接内存、线程过多。排查用 GC 日志、`jmap`、MAT、Arthas。
- GC 回答不要死背算法：说明对象通常先在年轻代分配，Minor GC 高频；晋升老年代后 Full GC 代价更高；线上重点看停顿、分配速率、晋升和存活对象。

### 6.2 并发

- `volatile` 保证可见性和一定的有序性，不保证 `i++` 原子性。
- `synchronized` 既保证互斥又提供可见性；`ReentrantLock` 支持可中断、超时、公平锁、多个 Condition。
- `ConcurrentHashMap` JDK 8 使用 CAS + synchronized 桶级控制；不要说“分段锁”——那是 JDK 7 主要实现。
- 线程池七参数：核心线程数、最大线程数、存活时间、时间单位、阻塞队列、线程工厂、拒绝策略。根据 CPU 密集/IO 密集、下游容量和压测设置，不能只套公式。

### 6.3 Spring

- IoC：容器负责对象创建、装配和生命周期；DI 是实现方式。
- AOP：通过代理在方法调用前后织入事务、日志、权限等横切逻辑。
- Bean 生命周期可按“实例化 -> 属性注入 -> Aware -> BeanPostProcessor 前 -> 初始化 -> 后置处理 -> 销毁”回答。
- Spring MVC：DispatcherServlet 分发到 HandlerMapping/HandlerAdapter，Controller 返回结果经 HttpMessageConverter 序列化。

### 6.4 接口设计与安全

- 验证码登录要考虑验证码 TTL、频率限制、一次性使用、手机号校验、token 续期。
- 所有写接口应考虑鉴权、参数校验、幂等键或业务唯一约束。
- 不在日志中打印密码、验证码、Token 或完整隐私数据；SQL 使用参数绑定防注入。

---

## 7. 场景题与回答模板

### 7.1 “QPS 突然翻 10 倍，你怎么办？”

1. 先止血：网关/Redis 限流、熔断、降级非关键读。
2. 查指标：Redis CPU/内存/慢日志，Kafka lag/分区热点，应用线程池和 GC，MySQL QPS/慢 SQL/锁等待。
3. 定位后扩展：Kafka 增分区并扩消费者、扩应用实例、优化热点 SQL/索引、批处理或拆分下游。
4. 复盘：压测、容量基线、告警阈值、演练与回滚预案。

### 7.2 “Kafka 挂了，用户看到下单成功了吗？”

当前接口在 Redis Lua 预扣和写 Outbox 成功后返回订单号，因此用户会看到“请求已受理”。Kafka 暂不可用时订单会停在 Outbox，恢复后重投。应在产品层将状态表达为“排队中/处理中”，并提供订单状态查询；若 Outbox 长时间堆积，触发告警和人工介入。

### 7.3 “Kafka 消息丢了怎么办？”

分层回答：Producer 用 `acks=all` 和重试；Redis Outbox 确保本地预扣后有可恢复记录；Consumer 成功处理后才提交 offset；最终依赖订单唯一索引幂等。单机 Kafka 仍有节点故障风险，生产需多副本、合理 ISR 和跨机房策略。

### 7.4 “如果让你继续优化，会做什么？”

按优先级回答：

1. 接入 Kafka consumer lag 与 Outbox 堆积告警，建立 DLT 重放工具；
2. 将 Redis Outbox 演进为 MySQL Transactional Outbox + CDC，或建立更完整的订单状态机；
3. 压测爆款券分区热点，调整 key 策略与分区数；
4. 为商户详情真正选择并接入一种击穿策略，补齐并发测试；
5. Kafka 生产部署多 broker、副本和 ACL，Redis 部署 Sentinel/Cluster 与持久化策略。

---

## 8. 面试前最后 15 分钟清单

- [ ] 能用 60 秒讲完项目，不堆技术名词。
- [ ] 能画出 Redis Lua -> Outbox -> Kafka -> MySQL -> DLT/补偿。
- [ ] 能解释为什么是“至少一次 + 幂等”，而不是“恰好一次”。
- [ ] 能解释 Kafka 分区、消费组、offset、lag，并说出 6 分区/4 并发的含义。
- [ ] 能解释 Cache Aside、缓存空值，以及逻辑过期异步重建如何避免热点缓存击穿。
- [ ] 能解释 `stock > 0` 条件扣减和用户-券唯一索引的职责。
- [ ] 遇到没做过的问题，先讲原理、风险和验证方式，不编造压测数字或线上经验。

## 9. 可核验代码索引

| 能力 | 文件 |
| --- | --- |
| Redis 秒杀与 Outbox 写入 | `src/main/resources/seckill.lua` |
| Outbox 租约领取 | `src/main/resources/outbox_claim.lua` |
| Kafka Topic、并发、重试 | `src/main/java/com/hmdp/config/KafkaConfig.java` |
| Outbox 投递 Kafka | `src/main/java/com/hmdp/service/impl/VoucherOrderOutboxDispatcher.java` |
| Kafka 消费订单 | `src/main/java/com/hmdp/service/impl/VoucherOrderKafkaConsumer.java` |
| DLT 与 Redis 补偿 | `src/main/java/com/hmdp/service/impl/VoucherOrderKafkaFailureRecoverer.java` |
| 事务落库与数据库兜底 | `src/main/java/com/hmdp/service/impl/VoucherOrderTransactionalService.java` |
| 缓存工具实现 | `src/main/java/com/hmdp/utils/CacheClient.java` |
| 商户详情实际使用路径 | `src/main/java/com/hmdp/service/impl/ShopServiceImpl.java` |

---

## 附录 A：其他业务模块与 Java 后端高频题

### A.1 验证码登录、Token 与 ThreadLocal

典型流程：校验手机号格式 -> 生成验证码并写 Redis（带 TTL） -> 校验验证码 -> 查询/创建用户 -> 生成随机 Token -> 将用户 DTO 写 Redis Hash 并设置 TTL。请求拦截器从 Header 取 Token、查 Redis、刷新 TTL，再放入 `ThreadLocal` 的 `UserHolder`。

- 为什么 Redis 存 DTO：减少敏感字段与无用字段暴露，认证态只需要 userId、昵称等。
- ThreadLocal 风险：Tomcat 线程复用，必须在拦截器 `afterCompletion` 调用 `remove()`；异步线程不会天然继承当前 ThreadLocal。
- 安全追问：验证码短 TTL、发送频率限制、错误次数限制、HTTPS、Token 失效与脱敏日志。

### A.2 Feed 流、滚动分页与共同关注

发布笔记后可将笔记 ID 推送到粉丝的 Redis ZSet，score 为发布时间；查询使用 `ZREVRANGEBYSCORE`，携带 `max`（上次最小时间戳）与 `offset`（相同时间戳的跳过数量）完成滚动分页。它比 `LIMIT offset,size` 更适合持续新增的数据流，避免深分页扫描及新增数据引起的重复/遗漏。

推模式读快但写放大，适合普通用户；拉模式写轻但读时聚合重，适合大 V；实际常采用普通用户推、大 V 拉的混合模式。共同关注使用 Redis Set 的 `SINTER`，不适合无限大集合上的高频实时求交。

### A.3 JVM、并发、集合

- JVM 内存：堆（对象）、虚拟机栈（栈帧/局部变量）、元空间（类元数据）。排查 OOM 用 GC 日志、`jmap`、MAT、Arthas；不能只靠加堆。
- `volatile` 保证可见性和一定有序性，不保证 `i++` 原子性；`synchronized` 同时提供互斥和可见性；`ReentrantLock` 支持可中断、超时和多个 Condition。
- `ConcurrentHashMap` 在 JDK 8 使用 CAS + synchronized 桶级控制；“分段锁”是 JDK 7 的主要实现。
- 线程池七参数：核心线程数、最大线程数、存活时间、单位、阻塞队列、线程工厂、拒绝策略。根据 CPU/IO 比例、下游容量和压测设置，不能机械套公式。
- `ArrayList` 随机访问快；`HashMap` JDK 8 是数组 + 链表/红黑树；重写 `equals` 必须同时重写 `hashCode`。

### A.4 Spring、事务与网络

- IoC 由容器负责对象创建和装配；AOP 通过代理织入事务、日志等横切逻辑。
- `@Transactional` 常失效原因：同类自调用绕过代理、非 public、Bean 未托管、异常被吞掉、异步线程不在原事务上下文。
- MySQL InnoDB MVCC 通过 undo log、Read View、版本链支持一致性读；`UPDATE ... WHERE stock > 0` 是当前读并会加锁。
- TCP 三次握手建立连接；超时不代表服务端未执行，因此接口重试必须与幂等设计配合。
- 常用 HTTP 码：400 参数错、401 未认证、403 无权限、409 冲突、429 限流、503 服务过载。

### A.5 线上排障回答框架

1. 明确影响范围：单接口、单实例、全量、特定用户或地域。
2. 看应用：QPS、P99、错误率、线程池、GC、CPU、堆内存。
3. 看依赖：Redis 内存/慢日志，Kafka lag/Rebalance，MySQL 慢 SQL/锁等待/连接池。
4. 使用 traceId、Arthas、jstack/jmap、`EXPLAIN` 逐层定位。
5. 先限流和降级止血，再修复根因，最后补监控、压测与复盘。

---

## 附录 B：40 个快速问答卡片

| 问题 | 关键词答案 |
| --- | --- |
| Kafka 顺序保证范围？ | 单分区；跨分区不保证。 |
| 分区越多越好吗？ | 不，增加文件、选举、Rebalance 和小批量开销。 |
| offset 存在哪里？ | Kafka 内部 `__consumer_offsets` Topic。 |
| 自动提交 offset 风险？ | 业务未处理完就提交，可能丢消息。 |
| 消费重复怎么办？ | 订单 ID、唯一索引、状态机或去重表。 |
| Redis Lua 能调用 Kafka 吗？ | 不能做外部网络 I/O，所以需要 Outbox。 |
| 缓存预热是什么？ | 热点前主动加载，降低冷启动 miss。 |
| 布隆过滤器误判？ | 可能误判存在，不会误判不存在。 |
| 什么是死锁？ | 多事务循环等待资源；固定加锁顺序、短事务、索引和重试。 |
| Explain 看什么？ | type、key、rows、Extra；警惕全表扫描/filesort。 |
| CAS 问题？ | ABA、自旋 CPU 消耗、单变量限制。 |
| 为什么 Outbox 会重复？ | Kafka 成功与删除本地记录非原子；以重复换不丢失。 |
| Outbox 为什么要租约？ | 多实例避免同时投递；宕机后可超时接管。 |
| DLT 为什么不能丢？ | 保存毒消息证据，修复后可重放。 |
| Kafka 挂了用户看到什么？ | 订单已受理、待处理；Outbox 恢复后补投，应有状态查询。 |
| Redis Sentinel vs Cluster？ | Sentinel 主从故障转移不分片；Cluster 同时分片和高可用。 |
| 为什么不用全局事务？ | 高并发下协调成本高，选择可靠消息、幂等与补偿实现最终一致。 |
| 如何证明没超卖？ | 并发压测后核验库存非负、订单不超过初始库存、用户券唯一。 |
| Kafka lag 涨怎么办？ | 查热点分区、消费者/Rebalance、处理耗时、DB 锁和失败重试，再针对性扩容优化。 |
| 优雅停机做什么？ | 停接流量、等待在途请求/消息、提交完成 offset、关闭连接与线程池。 |

## 附录 C：回答未知问题的万能模板

> 我会先确认这个场景对一致性、吞吐、延迟和可用性的优先级。若是本项目，我会先通过指标确认瓶颈位置，再用幂等、限流、重试、补偿和数据库最终约束保证正确性。具体参数不会凭经验拍脑袋，而是通过压测、监控和故障演练确定。
