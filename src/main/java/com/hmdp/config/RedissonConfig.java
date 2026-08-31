package com.hmdp.config;

import java.util.Arrays;
import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;
import org.redisson.config.SingleServerConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RedissonConfig {
    @Bean(destroyMethod = "shutdown")
    public RedissonClient redissonClient(
            @Value("${spring.redis.host:127.0.0.1}") String host,
            @Value("${spring.redis.port:6379}") int port,
            @Value("${spring.redis.password:}") String password,
            @Value("${spring.redis.sentinel.master:}") String sentinelMaster,
            @Value("${spring.redis.sentinel.nodes:}") String sentinelNodes) {
        Config config = new Config();
        if (sentinelMaster != null && !sentinelMaster.trim().isEmpty() && sentinelNodes != null && !sentinelNodes.trim().isEmpty()) {
            org.redisson.config.SentinelServersConfig servers = config.useSentinelServers().setMasterName(sentinelMaster);
            Arrays.stream(sentinelNodes.split(",")).map(String::trim).filter(value -> !value.isEmpty())
                    .forEach(node -> servers.addSentinelAddress("redis://" + node));
            if (password != null && !password.trim().isEmpty()) servers.setPassword(password);
        } else {
            SingleServerConfig server = config.useSingleServer().setAddress("redis://" + host + ":" + port);
            if (password != null && !password.trim().isEmpty()) server.setPassword(password);
        }
        return Redisson.create(config);
    }
}