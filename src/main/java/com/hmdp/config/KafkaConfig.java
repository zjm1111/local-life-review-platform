package com.hmdp.config;

import com.hmdp.service.impl.VoucherOrderKafkaFailureRecoverer;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.SeekToCurrentErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class KafkaConfig {
    @Bean
    public NewTopic voucherOrderTopic(SeckillKafkaProperties properties) {
        return new NewTopic(properties.getTopic(), properties.getPartitions(), properties.getReplicationFactor());
    }

    @Bean
    public NewTopic voucherOrderDltTopic(SeckillKafkaProperties properties) {
        return new NewTopic(properties.getDltTopic(), properties.getPartitions(), properties.getReplicationFactor());
    }

    @Bean("voucherOrderKafkaListenerContainerFactory")
    public ConcurrentKafkaListenerContainerFactory<String, String> voucherOrderKafkaListenerContainerFactory(
            ConsumerFactory<String, String> consumerFactory, SeckillKafkaProperties properties,
            VoucherOrderKafkaFailureRecoverer recoverer) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setConcurrency(properties.getConsumerConcurrency());
        factory.getContainerProperties().setAckOnError(false);
        factory.getContainerProperties().setAckMode(org.springframework.kafka.listener.ContainerProperties.AckMode.RECORD);
        factory.setErrorHandler(new SeekToCurrentErrorHandler(recoverer,
                new FixedBackOff(properties.getRetryBackoffMs(), properties.getMaxRetries() - 1)));
        return factory;
    }
}
