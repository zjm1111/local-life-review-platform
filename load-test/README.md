# 本地 JMeter 压测

## 前置条件

1. 启动 Redis、Kafka、MySQL 与应用；Kafka 异步链路使用 `8081` 后端端口。
2. 准备待测优惠券，并使 MySQL 与 Redis 中的秒杀库存一致。
3. 生成模拟用户及固定验证码：

```powershell
.\scripts\prepare-load-test.ps1 -Count 100
```

验证码只写入本地 Redis，不会发送真实短信。生成的 CSV 没有表头，包含 `phone,code` 两列，且会在 10 分钟后失效；压测前重新生成即可。

## 场景与命令

商户缓存查询：

```powershell
jmeter -n -t load-test\jmeter\shop-cache-query.jmx -Jthreads=50 -Jloops=100 -JshopId=1 -l load-test\results\shop.jtl -e -o load-test\results\shop-report
```

Kafka 异步秒杀：

```powershell
jmeter -n -t load-test\jmeter\seckill-kafka.jmx -Jthreads=100 -JvoucherId=2 -JusersCsv=target/load-test/users.csv -l load-test\results\kafka.jtl -e -o load-test\results\kafka-report
```

同步对照仅在 `loadtest` Profile 下存在：以 `--spring.profiles.active=local,loadtest` 启动应用，再运行：

```powershell
jmeter -n -t load-test\jmeter\seckill-sync.jmx -Jthreads=100 -JvoucherId=2 -JusersCsv=target/load-test/users.csv -l load-test\results\sync.jtl -e -o load-test\results\sync-report
```

每次 Kafka 与同步对照必须使用重新初始化的相同库存和不同的模拟用户集合。不要混用两种模式，也不要将登录请求的响应时间与秒杀接口统计混为一谈。

## 记录模板

| 场景 | 并发 | QPS | P95 | P99 | 错误率 | Kafka lag | 初始/剩余库存 | 最终订单 | 重复订单 | 超卖 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | --- |
| 商户缓存查询 | 待填写 | 待填写 | 待填写 | 待填写 | 待填写 | - | - | - | - | - |
| Kafka 异步秒杀 | 待填写 | 待填写 | 待填写 | 待填写 | 待填写 | 待填写 | 待填写 | 待填写 | 0 | 否 |
| 同步秒杀对照 | 待填写 | 待填写 | 待填写 | 待填写 | 待填写 | - | 待填写 | 待填写 | 0 | 否 |

压测后必须执行 `RELIABILITY-TESTING.md` 的库存、订单、Outbox 和 DLT 核验；只有真实结果才可写入项目 README 或简历。

MySQL 订单与库存核验可直接运行 [verify-seckill.sql](verify-seckill.sql)。Redis 侧同时检查：

```powershell
.\.tools\redis\redis-cli.exe ZCARD seckill:outbox:pending
.\.tools\redis\redis-cli.exe GET seckill:stock:2
```

将示例中的 `2` 替换为实际券 ID；正常完成后 Outbox 应为 `0`，重复订单 SQL 查询应返回零行。
