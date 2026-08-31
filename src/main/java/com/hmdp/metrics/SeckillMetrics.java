package com.hmdp.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.stereotype.Component;

@Component
public class SeckillMetrics {
    private final MeterRegistry registry;
    private final AtomicLong outboxPending = new AtomicLong();
    private final AtomicLong dlq = new AtomicLong();

    public SeckillMetrics(MeterRegistry registry) {
        this.registry = registry;
        registry.gauge("seckill.kafka.outbox.pending", outboxPending);
        registry.gauge("seckill.kafka.dlq", dlq);
    }

    public void increment(String metric) {
        Counter.builder(metric).register(registry).increment();
    }

    public void rejected(String reason) {
        Counter.builder("seckill.lua.rejected").tags(Tags.of("reason", reason)).register(registry).increment();
    }

    public void setOutboxPending(long value) { outboxPending.set(value); }
    public void setDlq(long value) { dlq.set(value); }
}
