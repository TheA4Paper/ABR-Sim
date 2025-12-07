package me.thea4paper.traffic;

import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.util.HashMap;
import java.util.Map;

public class AdaptiveStreamingSimulator {

    private static final double TIME_RESOLUTION = 0.1;
    private static final double CHUNK_DURATION = 4.0;

    private static final double MAX_BUFFER_S = 30.0;
    private static final double MIN_BUFFER_S = 10.0;
    private static final double REBUFFERING_DELAY_S = 2.0;

    private static final double MIN_PLAYBACK_BUFFER_S = 0.0;
    private static final double THROUGHPUT_SAFETY_FACTOR = 0.8;
    private static final double THROUGHPUT_WINDOWS = 3.0;

    private static final Map<Integer, Integer> BITRATE_LADDER = new HashMap<>();

    static {
        BITRATE_LADDER.put(0, 300);
        BITRATE_LADDER.put(1, 600);
        BITRATE_LADDER.put(2, 1200);
        BITRATE_LADDER.put(3, 2500);
        BITRATE_LADDER.put(4, 5000);

    }

    private static final int INITIAL_QUALITY = 1;

    private double currentTime = 0.0;
    private double videoBuffer = 0.0;
    private double totalDataDownloaded = 0.0;
    private double totalPlaybackTime = 0.0;
    private int currentQuality = INITIAL_QUALITY;
    private double chunkDownloadProgress = 0.0;
    private double currentChunkSize = 0.0;

    private double currentChunkDownloadTime = 0.0;

    private boolean isPlaying = false;
    private boolean isDownloading = false;
    private double timeToWaitAfterStall = 0.0;
    private int nextChunkIndex = 0;
    private int targetChunksToDownload = 0;
    private boolean isRefilling = false;

    private double currentThroughput = 0.0;

    private final double[] throughputHistory = new double[(int) THROUGHPUT_WINDOWS];
    private int historyIndex = 0;

    private static double getNetworkThroughputMbps(double time) {
        if (time > 100 && time < 200) {
            return 0.4;
        }
        return 10.0;
    }

    private PrintWriter csvWriter;
    private static final String CSV_FILE = "abr_throughput_simulation_log.csv";

    public AdaptiveStreamingSimulator() {
        try {
            csvWriter = new PrintWriter(new FileWriter(CSV_FILE));

            csvWriter.println("Timestamp,VideoBuffer,QualityLevel,BitrateKbps,CurrentThroughput_Mbps,IsPlaying,IsDownloading,TotalDataDownloaded_MB,IsRefilling,Event");
        } catch (IOException e) {
            System.err.println("Error setting up CSV logging: " + e.getMessage());
        }
    }

    public void runSimulation(double totalVideoDuration) {
        System.out.println("Starting Throughput ABR Simulation. Log file: " + CSV_FILE);

        targetChunksToDownload = (int) Math.ceil(MAX_BUFFER_S / CHUNK_DURATION);
        isRefilling = true;
        logEvent("START_INITIAL_REFILL");

        while (totalPlaybackTime < totalVideoDuration) {
            step();
            if (currentTime > 600.0) break;
        }

        logEvent("END");
        csvWriter.close();
        System.out.println("\nSimulation complete.");
        System.out.printf("Total Playback: %.2f s%n", totalPlaybackTime);
        System.out.printf("Total Downloaded: %.2f MB%n", totalDataDownloaded / 8.0);
    }

    private void step() {

        if (isPlaying) {
            videoBuffer -= TIME_RESOLUTION;
            totalPlaybackTime += TIME_RESOLUTION;

            if (videoBuffer <= MIN_PLAYBACK_BUFFER_S) {
                isPlaying = false;
                videoBuffer = MIN_PLAYBACK_BUFFER_S;
                timeToWaitAfterStall = REBUFFERING_DELAY_S;
                isDownloading = false;
                isRefilling = false;
                logEvent("STALL (Buffer Empty)");
            }
        }

        if (!isPlaying && timeToWaitAfterStall > 0) {
            timeToWaitAfterStall -= TIME_RESOLUTION;
            logEvent("REBUFFERING");
        }

        if (isDownloading) {
            double downloadedData = getNetworkThroughputMbps(currentTime) * TIME_RESOLUTION;
            chunkDownloadProgress += downloadedData;
            totalDataDownloaded += downloadedData;
            currentChunkDownloadTime += TIME_RESOLUTION;

            if (chunkDownloadProgress >= currentChunkSize) {

                double measuredThroughput = currentChunkSize / currentChunkDownloadTime;
                updateThroughputHistory(measuredThroughput);

                videoBuffer += CHUNK_DURATION;
                nextChunkIndex++;
                targetChunksToDownload = Math.max(0, targetChunksToDownload - 1);

                logEvent(String.format("CHUNK_COMPLETE @ Q%d. Measured Tput: %.2f Mbps", currentQuality, measuredThroughput));

                isDownloading = false;
                chunkDownloadProgress = 0.0;
                currentChunkDownloadTime = 0.0;
            }
        }

        if (!isDownloading && timeToWaitAfterStall <= 0) {

            if (!isRefilling && videoBuffer <= MIN_BUFFER_S) {
                double neededBuffer = MAX_BUFFER_S - videoBuffer;
                targetChunksToDownload = (int) Math.ceil(neededBuffer / CHUNK_DURATION);
                isRefilling = true;
                logEvent(String.format("REFILL_TRIGGERED (Need %d chunks)", targetChunksToDownload));
            }

            int newQuality = selectNextQuality();
            if (newQuality != currentQuality) {
                logEvent(String.format("QUALITY_SWITCH from Q%d to Q%d (Tput: %.2f Mbps)", currentQuality, newQuality, currentThroughput));
                currentQuality = newQuality;
            }

            if (isRefilling && targetChunksToDownload > 0) {
                isDownloading = true;
                currentChunkSize = calculateChunkSizeMB(currentQuality);
                logEvent(String.format("CHUNK_REQUEST @ Q%d (Chunk %d, %d remain)", currentQuality, nextChunkIndex, targetChunksToDownload));
            } else if (isRefilling && targetChunksToDownload == 0) {
                isRefilling = false;
                logEvent("REFILL_COMPLETE (IDLE)");
            }

            if (!isPlaying && videoBuffer > MIN_PLAYBACK_BUFFER_S) {
                isPlaying = true;
                logEvent("PLAYBACK_START");
            }
        }

        currentTime += TIME_RESOLUTION;

        if (!isDownloading || (currentTime * 10) % 10 == 0) {
            logState();
        }
    }

    private void updateThroughputHistory(double measuredThroughput) {

        throughputHistory[historyIndex] = measuredThroughput;
        historyIndex = (historyIndex + 1) % throughputHistory.length;

        double sum = 0.0;
        int count = 0;
        for (double tput : throughputHistory) {

            if (tput > 0.0) {
                sum += tput;
                count++;
            }
        }
        currentThroughput = (count > 0) ? (sum / count) : 0.0;
    }

    private int selectNextQuality() {

        double availableBandwidth = currentThroughput * THROUGHPUT_SAFETY_FACTOR;

        if (currentThroughput == 0.0) {
            return INITIAL_QUALITY;
        }

        int bestQuality = 0;

        for (Map.Entry<Integer, Integer> entry : BITRATE_LADDER.entrySet()) {
            int quality = entry.getKey();

            double bitrateMbps = entry.getValue() / 1000.0;

            if (bitrateMbps <= availableBandwidth) {
                if (quality > bestQuality) {
                    bestQuality = quality;
                }
            }
        }

        double currentBitrateMbps = BITRATE_LADDER.get(currentQuality) / 1000.0;

        if (bestQuality < currentQuality && bestQuality == currentQuality - 1) {

            if (currentBitrateMbps <= availableBandwidth) {
                return currentQuality;

            }
        }

        if (videoBuffer < MIN_BUFFER_S / 2.0 && currentQuality > 0) {
            return 0;
        }

        return bestQuality;
    }

    private double calculateChunkSizeMB(int qualityLevel) {
        double kbps = BITRATE_LADDER.getOrDefault(qualityLevel, BITRATE_LADDER.get(0));
        return (kbps * CHUNK_DURATION) / 1000.0;
    }

    private void logState() {
        log(null);
    }

    private void logEvent(String event) {
        log(event);
    }

    private void log(String event) {
        int bitrate = BITRATE_LADDER.getOrDefault(currentQuality, 0);
        String eventStr = (event != null) ? event : "STATE";

        csvWriter.println(String.format("%.1f,%.2f,%d,%d,%.2f,%b,%b,%.4f,%b,%s",
                currentTime,
                videoBuffer,
                currentQuality,
                bitrate,
                currentThroughput,
                isPlaying,
                isDownloading,
                totalDataDownloaded / 8.0,
                isRefilling,
                eventStr
        ));
    }

    public static void main(String[] args) {
        AdaptiveStreamingSimulator simulator = new AdaptiveStreamingSimulator();
        double totalVideoDuration = 300;
        simulator.runSimulation(totalVideoDuration);
    }
}