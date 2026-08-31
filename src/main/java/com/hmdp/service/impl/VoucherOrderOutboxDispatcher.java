package com.hmdp.service.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.hmdp.config.SeckillKafkaProperties;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.metrics.SeckillMetrics;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;

/** Reliably relays Lua-created Redis outbox records to Kafka. */
@Slf4j
@Component
public class VoucherOrderOutboxDispatcher {
    private static final String PENDING_KEY = "seckill:outbox:pending";
    private static final String ORDER_KEY_PREFIX = "seckill:outbox:order:";
    private static final DefaultRedisScript<String> CLAIM_SCRIPT = claimScript();

    private final StringRedisTemplate redis;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final SeckillKafkaProperties properties;
    private final SeckillMetrics metrics;

    public VoucherOrderOutboxDispatcher(StringRedisTemplate redis, KafkaTemplate<String, String> kafkaTemplate,
                                        ObjectMapper objectMapper, SeckillKafkaProperties properties, SeckillMetrics metrics) {
        this.redis = redis;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.properties = properties;
        this.metrics = metrics;
    }

    @Scheduled(fixedDelayString = "${seckill.kafka.dispatcher-interval-ms:1000}")
    public void dispatch() {
        for (int i = 0; i < properties.getDispatcherBatchSize(); i++) {
            String orderId = redis.execute(CLAIM_SCRIPT, Arrays.asList(PENDING_KEY, ORDER_KEY_PREFIX),
                    String.valueOf(System.currentTimeMillis()), String.valueOf(properties.getDispatcherLeaseMs()));
            if (orderId == null) break;
            send(orderId);
        }
        Long pending = redis.opsForZSet().zCard(PENDING_KEY);
        metrics.setOutboxPending(pending == null ? 0 : pending);
    }

    private void send(String orderId) {
        try {
            Map<Object, Object> fields = redis.opsForHash().entries(ORDER_KEY_PREFIX + orderId);
            if (fields.isEmpty()) {
                redis.opsForZSet().remove(PENDING_KEY, orderId);
                return;
            }
            VoucherOrder order = new VoucherOrder();
            order.setId(Long.valueOf(String.valueOf(fields.get("id"))));
            order.setUserId(Long.valueOf(String.valueOf(fields.get("userId"))));
            order.setVoucherId(Long.valueOf(String.valueOf(fields.get("voucherId"))));
            String payload = objectMapper.writeValueAsString(order);
            kafkaTemplate.send(properties.getTopic(), String.valueOf(order.getVoucherId()), payload)
                    .get(Duration.ofSeconds(10).toMillis(), java.util.concurrent.TimeUnit.MILLISECONDS);
            redis.delete(ORDER_KEY_PREFIX + orderId);
            redis.opsForZSet().remove(PENDING_KEY, orderId);
            metrics.increment("seckill.kafka.outbox.sent");
        } catch (Exception e) {
            metrics.increment("seckill.kafka.outbox.failed");
            log.warn("Kafka delivery for voucher order {} failed; it will be retried after its lease", orderId, e);
        }
    }

    private static DefaultRedisScript<String> claimScript() {
        DefaultRedisScript<String> script = new DefaultRedisScript<>();
        script.setLocation(new ClassPathResource("outbox_claim.lua"));
        script.setResultType(String.class);
        return script;
    }
}
