package com.trading.candle.aggregator.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class CandleIntervalUtil {

    private static final Logger logger = LoggerFactory.getLogger(CandleIntervalUtil.class);

    public static long toSeconds(String interval) {
        return switch (interval) {
            case "1s" -> 1;
            case "5s" -> 5;
            case "1m" -> 60;
            case "5m" -> 300;
            case "15m" -> 900;
            case "1h" -> 3600;
            case "4h" -> 14400;
            case "1d" -> 86400;
            default -> throw new IllegalArgumentException("Unsupported interval: " + interval);
        };
    }

    public static long alignTime(long timestamp, String interval) {
        long seconds = toSeconds(interval);
        return (timestamp / seconds) * seconds;
    }

//    public static long alignTimeWithDelay(long timestamp, String interval) {
//        long seconds = toSeconds(interval);
//        long alignedTime = (timestamp / seconds) * seconds;//120 / 60 = 2 * 60 = 120
//
//        // Allow for slight delays (up to 10% of interval)
//        long delayThreshold = seconds / 10;
//        if (timestamp - alignedTime > delayThreshold) {
//            // If event is significantly delayed, align to next interval
//            System.out.println("discarded"+ interval);
//            //return alignedTime + seconds;
//            throw new RuntimeException("event dicarded");
//        }
//
//        return alignedTime;
//    }

    public static long alignTimeWithDelay(long eventTimestamp, String interval) throws Exception {
        long seconds = toSeconds(interval);

        // candle start time
        long candleStart = (eventTimestamp / seconds) * seconds;

        // candle close time
        long candleClose = candleStart + seconds;

        // watermark (6 seconds)
        long watermark = candleClose + 6;

        // current system arrival time
        long arrivalTime = System.currentTimeMillis() / 1000;

        if (arrivalTime > watermark) {
            logger.warn("Event discarded due to watermark exceeded: interval={}, eventTime={}, watermark={}, arrivalTime={}",
                    interval, eventTimestamp, watermark, arrivalTime);
            throw new RuntimeException("Event discarded (watermark exceeded)");
        }

        return candleStart;
    }
}