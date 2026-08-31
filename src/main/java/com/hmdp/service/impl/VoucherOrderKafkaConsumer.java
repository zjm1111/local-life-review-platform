package com.hmdp.service.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.hmdp.config.SeckillKafkaProperties;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.metrics.SeckillMetrics;
import com.hmdp.service.OrderPersistResult;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import static com.hmdp.utils.RedisConstants.SECKILL_STOCK_KEY;

@Slf4j
@Component
public class VoucherOrderKafkaConsumer {
    private final ObjectMapper objectMapper;
    private final VoucherOrderTransactionalService transactionalService;
    private final StringRedisTemplate redis;
    private final SeckillMetrics metrics;

    public VoucherOrderKafkaConsumer(ObjectMapper objectMapper, VoucherOrderTransactionalService transactionalService,
                                     StringRedisTemplate redis, SeckillMetrics metrics) {
        this.objectMapper = objectMapper;
        this.transactionalService = transactionalService;
        this.redis = redis;
        this.metrics = metrics;
    }

    @KafkaListener(topics = "${seckill.kafka.topic}", containerFactory = "voucherOrderKafkaListenerContainerFactory")
    public void consume(String payload) {
        try {
            VoucherOrder order = objectMapper.readValue(payload, VoucherOrder.class);
            OrderPersistResult result = transactionalService.createVoucherOrder(order);
            if (result == OrderPersistResult.CREATED) {
                metrics.increment("seckill.order.persisted");
                return;
            }
            if (result == OrderPersistResult.DUPLICATE) {
                metrics.increment("seckill.order.idempotent");
                return;
            }
            if (result == OrderPersistResult.DB_OUT_OF_STOCK) {
                redis.opsForValue().set(SECKILL_STOCK_KEY + order.getVoucherId(), "0");
                throw new VoucherOrderProcessingException("database_stock_exhausted", false, null);
            }
            throw new VoucherOrderProcessingException("user_lock_unavailable", true, null);
        } catch (VoucherOrderProcessingException e) {
            metrics.increment("seckill.order.retry");
            throw e;
        } catch (Exception e) {
            metrics.increment("seckill.order.persist_failed");
            throw new VoucherOrderProcessingException(e.getClass().getSimpleName(), true, e);
        }
    }
}
