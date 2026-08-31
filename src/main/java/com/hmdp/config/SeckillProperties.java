package com.hmdp.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Data
@Component
@ConfigurationProperties(prefix = "seckill")
public class SeckillProperties {
    private RateLimit rateLimit = new RateLimit();

    @Data
    public static class RateLimit {
        private int userCapacity = 3;
        private double userRefillPerSecond = 0.3D;
        private int voucherCapacity = 1000;
        private double voucherRefillPerSecond = 100D;
        private long keyTtlSeconds = 60;
    }
}
