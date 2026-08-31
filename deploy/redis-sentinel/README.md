# Redis Sentinel（1 主 1 从 3 Sentinel）

在此目录运行 `docker compose up -d` 启动生产拓扑演练环境。应用以 `sentinel` Profile 启动：

```powershell
$env:SPRING_PROFILES_ACTIVE = 'sentinel'
java -jar target/hm-dianping-0.0.1-SNAPSHOT.jar
```

Sentinel 对外端口为 `26379`、`26380`、`26381`。停止 `redis-master` 后，至少两台 Sentinel 会选举副本提升为新主库；应用和 Redisson 都经 Sentinel 重新发现主库。

该 Compose 文件不设置密码，仅用于本地演练。生产环境应通过机密管理提供 `REDIS_PASSWORD`，同时让三台 Sentinel 分布到独立故障域。
