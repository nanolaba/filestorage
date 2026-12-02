package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.util.DayHistory;

import java.time.Instant;

/**
 * What {@code <root>/statistics/} holds: the history of days and the bookkeeping of the files. The fields are
 * changed by {@code FileStorageInfo} under the lock of {@link StatisticsFiles}; {@link StatisticsFiles#write} updates
 * {@code generation}, {@code infoFiles}, {@code infoBytes} and {@code zone} to what it has written.
 */
final class StoredStatistics {

    DayHistory history;
    /** When the statistics began to be kept; null if they never were. */
    Instant trackingSince;
    /** When the last finished walk began; null if none did. */
    Instant lastRebuild;
    /** When an automatic walk under way, or one whose process died, claimed the root; null if none did. */
    Instant walkClaimed;
    Instant lastFlush;
    /** How many times the files were written; another instance sees by it that it must read them again. */
    long generation;
    /** The totals the last write put into {@code info.properties}. */
    long infoFiles;
    long infoBytes;
    /** True if something in the files could not be understood and was skipped. */
    boolean damaged;
    /** The id of the zone the days were counted in, as the files record it; null if they don't. */
    String zone;
}
