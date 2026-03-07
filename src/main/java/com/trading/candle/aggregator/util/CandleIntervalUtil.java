package com.trading.candle.aggregator.util;

public class CandleIntervalUtil {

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

        long seconds = toSeconds(interval);//60

        // candle start time
        long candleStart = (eventTimestamp / seconds) * seconds;//12:01:02 // 12:01 c =  01 - 02

        // candle close time
        long candleClose = candleStart + seconds; // 12:02

        // watermark (6 seconds)
        long watermark = candleClose + 6; //12:02:06
        // current system arrival time
        long arrivalTime = System.currentTimeMillis() / 1000; // 12:02:07
        if (arrivalTime > watermark) {
            System.out.println("Event discarded due to watermark: " + interval);
            throw new RuntimeException("Event discarded (watermark exceeded)");
        }

        return candleStart;
    }
}
