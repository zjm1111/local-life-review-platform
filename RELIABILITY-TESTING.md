# Kafka 秒杀可靠性验证

## 本地启动

运行 `start-hmdp.cmd`。脚本会启动本机 Redis，并通过 `deploy/kafka/docker-compose.yml` 启动单节点 Kafka（`localhost:9092`）。应用会创建 `seckill.voucher-order` 与 `seckill.voucher-order.DLT` 两个 Topic。

## 可观测性

- `GET /actuator/prometheus`：`seckill_kafka_outbox_pending`、`seckill_kafka_dlq`、订单成功/失败/重试/补偿指标。
- Kafka 消费积压通过 consumer group `hmdp-voucher-orders` 的 lag 监控；主 Topic 有 6 个分区，默认 4 个并发消费者。
- Redis 待投递记录：`seckill:outbox:pending`（有序集合）及 `seckill:outbox:order:{orderId}`（Hash）。它们不是消息队列，仅用于 Redis 预扣与 Kafka 发送之间的故障恢复。

## 验收场景

1. 同一登录用户并发调用 100 次 `/voucher-order/seckill/{voucherId}`，确认 `tb_voucher_order` 中该 `(user_id, voucher_id)` 最多一条。
2. 多用户抢有限库存后，确认 `tb_seckill_voucher.stock >= 0` 且订单数不大于初始库存。
3. Kafka 不可用时发起秒杀：Redis 待投递记录保留；恢复 Kafka 后记录被投递并完成落库。
4. 在 Kafka 已确认但投递器尚未清理 Redis 记录时重启应用：允许 Kafka 收到重复消息，但数据库最终只有一笔订单。
5. 人为制造连续三次落库异常：消息进入 `seckill.voucher-order.DLT`；订单未落库时 Redis 预扣库存与一人一单标记被补偿。
6. 对同一 Kafka 订单消息重复投递：`tb_voucher_order` 只保留一行，数据库库存不会额外扣减。
7. 同一用户并发抢同一券：仅创建一笔订单；同一用户抢不同券时，`lock:order:{userId}:{voucherId}` 不会互相阻塞。
8. 重复执行 `seckill_compensate.lua`：第一次归还库存并移除资格，后续调用返回 0，不重复回补。
