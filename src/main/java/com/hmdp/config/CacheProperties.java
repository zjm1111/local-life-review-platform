package com.hmdp.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Data
@Component
@ConfigurationProperties(prefix = "cache")
public class CacheProperties {
    private long nullTtlMinutes = 2;
    private long shopTtlJitterMinutes = 5;
    private long lockTtlSeconds = 10;
}
