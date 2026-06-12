package org.example.kafkatradeprocessor.repository;


import org.example.kafkatradeprocessor.model.TradeEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public interface TradeRepository extends JpaRepository<TradeEntity, String> {

    List<TradeEntity> findBySymbolAndStatus(String symbol, String status);
}
