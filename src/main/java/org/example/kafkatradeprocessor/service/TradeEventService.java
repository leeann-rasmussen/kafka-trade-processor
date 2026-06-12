package org.example.kafkatradeprocessor.service;

import org.example.kafkatradeprocessor.exception.NonRetryableException;
import org.example.kafkatradeprocessor.exception.RetryableException;
import org.example.kafkatradeprocessor.model.TradeEntity;
import org.example.kafkatradeprocessor.model.TradeEvent;
import org.example.kafkatradeprocessor.repository.TradeRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;

@Service
public class TradeEventService {


    private final TradeRepository tradeRepository;

    public TradeEventService(TradeRepository tradeRepository) {
        this.tradeRepository = tradeRepository;
    }

    Logger logger = LoggerFactory.getLogger(TradeEventService.class);


    public void process(TradeEvent event) {
        try {
            TradeEntity trade = new TradeEntity(event.getTradeId(), event.getSymbol(), event.getQuantity(),
                    event.getPrice(), "PROCESSED", LocalDateTime.now());

            tradeRepository.save(trade);
            logger.info("Persisted trade {}", event.getTradeId());

        } catch (DataIntegrityViolationException e) {
            // bad data, retrying won't help — non-retryable
            throw new NonRetryableException("Invalid trade data", e);

        } catch (DataAccessException e) {
            // DB temporarily unavailable — retryable
            throw new RetryableException("Database unavailable", e);

        }
        // in a real app: publish position update event, trigger downstream processing

    }

    public boolean isAlreadyProcessed(String tradeId) {
        return tradeRepository.existsById(tradeId);
    }
}
