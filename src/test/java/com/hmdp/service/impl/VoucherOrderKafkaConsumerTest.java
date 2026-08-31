package com.hmdp.service.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.metrics.SeckillMetrics;
import com.hmdp.service.OrderPersistResult;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class VoucherOrderKafkaConsumerTest {
    @Mock private ObjectMapper objectMapper;
    @Mock private VoucherOrderTransactionalService transactionalService;
    @Mock private StringRedisTemplate redis;
    @Mock private ValueOperations<String, String> values;
    @Mock private SeckillMetrics metrics;

    @Test
    void duplicateKafkaRecordIsAcknowledgedAsAnIdempotentSuccess() throws Exception {
        VoucherOrder order = order();
        when(objectMapper.readValue("payload", VoucherOrder.class)).thenReturn(order);
        when(transactionalService.createVoucherOrder(order)).thenReturn(OrderPersistResult.DUPLICATE);
        VoucherOrderKafkaConsumer consumer = new VoucherOrderKafkaConsumer(objectMapper, transactionalService, redis, metrics);

        assertDoesNotThrow(() -> consumer.consume("payload"));
        verify(metrics).increment("seckill.order.idempotent");
    }

    @Test
    void databaseStockExhaustedIsRetriedThenRecoveredWithoutStockCompensation() throws Exception {
        VoucherOrder order = order();
        when(objectMapper.readValue("payload", VoucherOrder.class)).thenReturn(order);
        when(transactionalService.createVoucherOrder(order)).thenReturn(OrderPersistResult.DB_OUT_OF_STOCK);
        when(redis.opsForValue()).thenReturn(values);
        VoucherOrderKafkaConsumer consumer = new VoucherOrderKafkaConsumer(objectMapper, transactionalService, redis, metrics);

        VoucherOrderProcessingException error = assertThrows(VoucherOrderProcessingException.class,
                () -> consumer.consume("payload"));
        org.junit.jupiter.api.Assertions.assertFalse(error.shouldCompensate());
        verify(metrics).increment("seckill.order.retry");
    }

    private VoucherOrder order() {
        VoucherOrder order = new VoucherOrder();
        order.setId(1L);
        order.setUserId(2L);
        order.setVoucherId(3L);
        return order;
    }
}
