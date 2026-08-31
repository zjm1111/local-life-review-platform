package com.hmdp.service.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.hmdp.config.SeckillKafkaProperties;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.metrics.SeckillMetrics;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.stereotype.Component;

import java.util.Collections;
import java.util.concurrent.TimeUnit;

/** Sends permanently failed records to the Kafka DLT and compensates their Redis reservation when required. */
@Slf4j
@Component
public class VoucherOrderKafkaFailureRecoverer implements ConsumerRecordRecoverer {
    private static final DefaultRedisScript<Long> COMPENSATE_SCRIPT = compensationScript();
    private final ObjectMapper objectMapper;
    private final StringRedisTemplate redis;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final SeckillKafkaProperties properties;
    private final SeckillMetrics metrics;

    public VoucherOrderKafkaFailureRecoverer(ObjectMapper objectMapper, StringRedisTemplate redis,
                                             KafkaTemplate<String, String> kafkaTemplate,
                                             SeckillKafkaProperties properties, SeckillMetrics metrics) {
        this.objectMapper = objectMapper;
        this.redis = redis;
        this.kafkaTemplate = kafkaTemplate;
        this.properties = properties;
        this.metrics = metrics;
    }

    @Override
    public void accept(ConsumerRecord<?, ?> record, Exception failure) {
        try {
            VoucherOrder order = objectMapper.readValue(String.valueOf(record.value()), VoucherOrder.class);
            if (shouldCompensate(failure)) {
                redis.execute(COMPENSATE_SCRIPT, Collections.emptyList(),
                        String.valueOf(order.getVoucherId()), String.valueOf(order.getUserId()));
                metrics.increment("seckill.order.compensated");
            }
            kafkaTemplate.send(properties.getDltTopic(), String.valueOf(record.key()), String.valueOf(record.value()))
                    .get(10, TimeUnit.SECONDS);
            metrics.increment("seckill.order.dlq");
            log.error("Voucher order {} exhausted Kafka retries and was sent to {}", order.getId(), properties.getDltTopic(), failure);
        } catch (Exception e) {
            throw new IllegalStateException("Unable to recover Kafka voucher-order record", e);
        }
    }

    private static DefaultRedisScript<Long> compensationScript() {
        DefaultRedisScript<Long> script = new DefaultRedisScript<>();
        script.setLocation(new ClassPathResource("seckill_compensate.lua"));
        script.setResultType(Long.class);
        return script;
    }

    private boolean shouldCompensate(Throwable failure) {
        Throwable current = failure;
        while (current != null) {
            if (current instanceof VoucherOrderProcessingException) {
                return ((VoucherOrderProcessingException) current).shouldCompensate();
            }
            current = current.getCause();
        }
        return true;
    }
}
