package com.hmdp.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Data
@Component
@ConfigurationProperties(prefix = "seckill.kafka")
public class SeckillKafkaProperties {
    private String topic = "seckill.voucher-order";
    private String dltTopic = "seckill.voucher-order.DLT";
    private int partitions = 6;
    private short replicationFactor = 1;
    private int consumerConcurrency = 4;
    private int maxRetries = 3;
    private long retryBackoffMs = 1000;
    private int dispatcherBatchSize = 100;
    private long dispatcherLeaseMs = 30000;
    private long dispatcherIntervalMs = 1000;
}
