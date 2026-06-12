package org.example.kafkatradeprocessor.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.example.kafkatradeprocessor.model.TradeEvent;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class KafkaConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Bean
    public NewTopic tradeEventsTopic() {
        return TopicBuilder.name("trade-events")
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public DefaultErrorHandler errorHandler(KafkaTemplate<String, TradeEvent> kafkaTemplate) {
        DeadLetterPublishingRecoverer recoverer =
                new DeadLetterPublishingRecoverer(kafkaTemplate);
        return new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 3));
    }

    @Bean
    public DeadLetterPublishingRecoverer recoverer(KafkaTemplate<String, TradeEvent> kafkaTemplate) {
        return new DeadLetterPublishingRecoverer(kafkaTemplate);
    }
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, TradeEvent>
    kafkaListenerContainerFactory(
            ConsumerFactory<String, TradeEvent> consumerFactory,
            DefaultErrorHandler errorHandler) {

        ConcurrentKafkaListenerContainerFactory<String, TradeEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setCommonErrorHandler(errorHandler);
        factory.setConcurrency(3); // one thread per partition
        factory.getContainerProperties().setAckMode(
                ContainerProperties.AckMode.MANUAL
        );
        return factory;
    }
}