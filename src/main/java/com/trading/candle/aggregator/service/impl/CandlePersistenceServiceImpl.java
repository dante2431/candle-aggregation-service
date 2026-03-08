package com.trading.candle.aggregator.service.impl;

import com.trading.candle.aggregator.entity.CandleEntity;
import com.trading.candle.aggregator.repository.CandleRepository;
import com.trading.candle.aggregator.service.CandlePersistenceService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.ApplicationContext;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

@Service
public class CandlePersistenceServiceImpl implements CandlePersistenceService {

    private static final Logger logger = LoggerFactory.getLogger(CandlePersistenceServiceImpl.class);

    private final CandleRepository candleRepository;
    private final Executor virtualExecutor;
    private final ApplicationContext applicationContext;

    public CandlePersistenceServiceImpl(CandleRepository candleRepository,
                                        @Qualifier("virtualExecutor") Executor virtualExecutor,
                                        ApplicationContext applicationContext) {
        this.candleRepository = candleRepository;
        this.virtualExecutor = virtualExecutor;
        this.applicationContext = applicationContext;
    }

    @Override
    public CompletableFuture<Void> persistCandles(List<CandleEntity> candles) {
        if (candles.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }

        return CompletableFuture.runAsync(() -> {
            try {
                CandlePersistenceService proxy = applicationContext.getBean(CandlePersistenceService.class);
                proxy.persistCandlesTransactional(candles);
                logger.info("Successfully persisted {} candles", candles.size());
            } catch (Exception e) {
                logger.error("Failed to persist candles: {}", e.getMessage(), e);
                throw new RuntimeException("Failed to persist candles", e);
            }
        }, virtualExecutor);
    }

    @Transactional(propagation = org.springframework.transaction.annotation.Propagation.REQUIRES_NEW)
    public void persistCandlesTransactional(List<CandleEntity> candles) {
        persistCandlesBulk(candles);
    }

    private void persistCandlesBulk(List<CandleEntity> candles) {
        if (candles.isEmpty()) {
            return;
        }

        // Group candles by symbol and interval using simple for loop
        Map<String, List<CandleEntity>> groupedCandles = new HashMap<>();
        for (CandleEntity candle : candles) {
            String key = candle.getSymbol() + "_" + candle.getCandleInterval();
            groupedCandles.computeIfAbsent(key, k -> new ArrayList<>()).add(candle);
        }

        List<CandleEntity> allCandlesToSave = new ArrayList<>();

        // Process each group
        for (List<CandleEntity> group : groupedCandles.values()) {
            processCandleGroup(group, allCandlesToSave);
        }

        // Single saveAll operation for both inserts and updates
        if (!allCandlesToSave.isEmpty()) {
            candleRepository.saveAll(allCandlesToSave);
            logger.info("Saved {} candles (inserts + updates)", allCandlesToSave.size());
        }
    }

    private void processCandleGroup(List<CandleEntity> group, List<CandleEntity> allCandlesToSave) {
        if (group.isEmpty()) {
            return;
        }

        // Get open times using simple for loop
        List<Long> openTimes = new ArrayList<>();
        for (CandleEntity candle : group) {
            openTimes.add(candle.getOpenTime());
        }

        String symbol = group.get(0).getSymbol();
        String interval = group.get(0).getCandleInterval();

        List<CandleEntity> existingCandles = candleRepository
                .findBySymbolAndCandleIntervalAndOpenTimeIn(symbol, interval, openTimes);

        // Create lookup map using simple for loop
        Map<Long, CandleEntity> existingMap = new HashMap<>();
        for (CandleEntity existing : existingCandles) {
            existingMap.put(existing.getOpenTime(), existing);
        }

        // Process each candle in the group
        for (CandleEntity candle : group) {
            CandleEntity existing = existingMap.get(candle.getOpenTime());
            if (existing != null) {
                // Update existing candle with new values
                existing.setHighPrice(Math.max(existing.getHighPrice(), candle.getHighPrice()));
                existing.setLowPrice(Math.min(existing.getLowPrice(), candle.getLowPrice()));
                existing.setClosePrice(candle.getClosePrice());
                existing.setVolume(existing.getVolume() + candle.getVolume());
                allCandlesToSave.add(existing);
            } else {
                // New candle to insert
                allCandlesToSave.add(candle);
            }
        }
    }
}
