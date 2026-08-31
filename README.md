# 高并发本地生活点评平台

基于 Spring Boot、Redis、MySQL 和 Kafka 的本地生活服务项目，包含验证码登录、商户查询与 GEO 检索、笔记互动、Feed 流及优惠券秒杀。项目重点是将高并发秒杀从“能运行”完善到“可验证、可解释”。

## 核心技术

Spring Boot · MyBatis-Plus · MySQL · Redis · Redisson · Kafka · Lua · Prometheus

## 秒杀架构

```mermaid
sequenceDiagram
    participant C as Client
    participant R as Redis Lua
    participant O as Redis Outbox
    participant K as Kafka
    participant DB as MySQL

    C->>R: 限流、库存与一人一单校验
    R->>O: 原子写入待投递订单
    O->>K: Broker 确认后删除 Outbox
    K->>DB: Consumer 事务落库
    DB-->>K: 成功提交 Offset
    K-->>K: 失败固定退避重试 3 次
    K-->>R: 最终失败时幂等补偿库存/资格
    K-->>K: 写入 DLT
```

### 可靠性与幂等

- Lua 原子完成库存预扣、一人一单校验和 Redis Outbox 写入，避免 Redis 成功后消息未记录。
- Outbox 投递器通过 ZSet 租约领取消息；Kafka Broker 确认成功后清理，异常或宕机后自动重投。
- 采用至少一次投递语义：Kafka 重复消息由订单 ID 校验和 `(user_id, voucher_id)` 唯一索引幂等处理。
- Redisson 使用 `lock:order:{userId}:{voucherId}`，只降低多实例下同一用户同券的重复消费竞争；它不是最终正确性保障。
- MySQL `stock > 0` 条件扣减防止库存变负；唯一索引冲突会触发事务回滚，避免无效库存扣减。
- 消费失败固定退避重试 3 次，最终写入 `seckill.voucher-order.DLT`；未落库订单通过 Lua 仅补偿一次 Redis 库存与购买资格。

## 缓存方案

- Cache Aside：更新数据库后删除缓存。
- 缓存空值：短 TTL 防止不存在商户持续穿透 MySQL。
- 逻辑过期 + 异步重建：热点商户过期时返回旧值，仅一个线程持锁刷新。
- TTL 随机抖动：商户缓存写入时增加随机分钟数，降低集中失效风险。

## 本地运行

1. 启动 MySQL，并导入 `src/main/resources/db/hmdp.sql`。
2. 启动 Redis 与 Kafka；Kafka 默认地址为 `127.0.0.1:9092`。
3. 使用 `local` Profile 启动：`start-hmdp.cmd`。若本机没有 Nginx，可直接访问后端 `http://127.0.0.1:8081`。
4. 健康和指标端点：`/actuator/health`、`/actuator/prometheus`。

连接配置通过环境变量提供：`MYSQL_URL`、`MYSQL_USERNAME`、`MYSQL_PASSWORD`、`REDIS_HOST`、`REDIS_PORT`、`REDIS_PASSWORD` 和 `KAFKA_BOOTSTRAP_SERVERS`。仓库不包含任何实际环境密码。

同步对照接口仅用于压测。用 `local,loadtest` Profile 启动后，可访问 `POST /voucher-order/benchmark/sync-seckill/{voucherId}`；正常 Profile 不会注册该接口。

## 验证与压测

- Kafka/库存/补偿故障验证见 [RELIABILITY-TESTING.md](RELIABILITY-TESTING.md)。
- JMeter 场景、模拟手机号准备和结果模板见 [load-test/README.md](load-test/README.md)。
- 性能数据必须由本地真实环境跑出后填写，当前仓库不预置或虚构 QPS、P95、P99 等结果。

## 面试重点

1. 为什么 Lua 能前置防超卖，而数据库仍要条件更新与唯一索引兜底？
2. 为什么用 Kafka 替换 Redis Stream，Kafka 积压如何监控和处理？
3. Redis 预扣与 Kafka 发送无法原子提交时，Outbox 如何保证至少一次投递？
4. Kafka 重复消费、重试、DLT 与 Redis 幂等补偿如何协作？
5. 逻辑过期为何能避免热点 Key 击穿，代价是什么？
