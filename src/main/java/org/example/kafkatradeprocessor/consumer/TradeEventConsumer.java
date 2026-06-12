package org.example.kafkatradeprocessor.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.example.kafkatradeprocessor.exception.RetryableException;
import org.example.kafkatradeprocessor.model.TradeEvent;
import org.example.kafkatradeprocessor.service.TradeEventService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

@Service

public class TradeEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(TradeEventConsumer.class);

    private final TradeEventService tradeEventService;
    private final DeadLetterPublishingRecoverer deadLetterPublisher;
    private final KafkaTemplate<String, TradeEvent> kafkaTemplate;

    public TradeEventConsumer(TradeEventService tradeEventService, DeadLetterPublishingRecoverer recoverer, KafkaTemplate<String, TradeEvent> kafkaTemplate) {
        this.tradeEventService = tradeEventService;
        this.deadLetterPublisher = recoverer;
        this.kafkaTemplate = kafkaTemplate;
    }

    @KafkaListener(
            topics = "${kafka.topics.trade-events}",
            groupId = "${kafka.consumer.group-id}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void listen(
            ConsumerRecord<String, TradeEvent> record,
            Acknowledgment acknowledgment) {

        log.info("Received trade event: topic={}, partition={}, offset={}, key={}",
                record.topic(),
                record.partition(),
                record.offset(),
                record.key());

        try {
            // idempotency check
            if (tradeEventService.isAlreadyProcessed(record.key())) {
                log.warn("Duplicate trade event {}, skipping", record.key());
                acknowledgment.acknowledge();
                return;
            }

            // process
            tradeEventService.process(record.value());

            // ack on success
            acknowledgment.acknowledge();
            log.info("Successfully processed trade {}", record.key());

        } catch (RetryableException e) {
            // transient failure — don't ack, let error handler retry
            log.warn("Retryable error on trade {}, will retry", record.key(), e);
            throw e;

        } catch (Exception e) {
            // non-retryable — ack to avoid poison pill, route to DLT
            log.error("Fatal error on trade {}, routing to DLT", record.key(), e);
            kafkaTemplate.send(
                    record.topic() + ".DLT",
                    record.key(),
                    record.value()
            );
            acknowledgment.acknowledge();
        }
    }
}
