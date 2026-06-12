package org.example.kafkatradeprocessor.service;

import org.example.kafkatradeprocessor.model.TradeEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class TradeEventService {

    Logger logger = LoggerFactory.getLogger(TradeEventService.class);
    public void process(TradeEvent event) {
        logger.info("Processing {} of {} shares of {} at ${}",
                event.getEventType(),
                event.getQty(),
                event.getSymbol(),
                event.getPrice());

        // business logic here
        // in a real app: persist to DB, update positions, trigger downstream events
    }
}
