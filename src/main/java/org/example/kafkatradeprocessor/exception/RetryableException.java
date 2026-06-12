package org.example.kafkatradeprocessor.exception;

/* This custom exception is to handle when TradeEventConsumer.listen fails. The distinction
    is important since we want the consumer to retry when throwing this exception
*/
public class RetryableException extends RuntimeException {
    public RetryableException(String message, Throwable cause) {
        super(message, cause);
    }
}