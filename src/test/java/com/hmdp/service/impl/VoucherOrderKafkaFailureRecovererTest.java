package com.hmdp.service.impl;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.hmdp.config.SeckillKafkaProperties;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.metrics.SeckillMetrics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.util.concurrent.SettableListenableFuture;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class VoucherOrderKafkaFailureRecovererTest {
    @Mock private ObjectMapper objectMapper;
    @Mock private StringRedisTemplate redis;
    @Mock private KafkaTemplate<String, String> kafkaTemplate;
    @Mock private SeckillKafkaProperties properties;
    @Mock private SeckillMetrics metrics;

    @Test
    void databaseStockExhaustedGoesToDltWithoutRedisCompensation() throws Exception {
        VoucherOrder order = new VoucherOrder();
        order.setId(1L);
        order.setUserId(2L);
        order.setVoucherId(3L);
        when(objectMapper.readValue("payload", VoucherOrder.class)).thenReturn(order);
        when(properties.getDltTopic()).thenReturn("seckill.voucher-order.DLT");
        SettableListenableFuture future = new SettableListenableFuture();
        future.set(null);
        when(kafkaTemplate.send(anyString(), anyString(), anyString())).thenReturn(future);

        VoucherOrderKafkaFailureRecoverer recoverer = new VoucherOrderKafkaFailureRecoverer(
                objectMapper, redis, kafkaTemplate, properties, metrics);
        recoverer.accept(new ConsumerRecord<String, String>("orders", 0, 0, "3", "payload"),
                new VoucherOrderProcessingException("database_stock_exhausted", false, null));

        verify(redis, never()).execute(any(), any(), any());
        verify(kafkaTemplate).send("seckill.voucher-order.DLT", "3", "payload");
    }
}
