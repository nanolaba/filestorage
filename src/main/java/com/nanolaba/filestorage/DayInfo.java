package com.nanolaba.filestorage;

import java.time.LocalDate;

/**
 * Statistics of one day of a storage. The values are never negative, except the volume ones, which are -1 when the
 * volume was not measured.
 *
 * @param date         the day, in the time zone of the statistics
 * @param addedFiles   files saved during the day: new files and new versions of files
 * @param addedBytes   their size
 * @param removedFiles files deleted or replaced during the day
 * @param removedBytes their size
 * @param files        files at the end of the day (today: now)
 * @param bytes        their size
 * @param volumeTotal  size of the volume, the last measure of the day, or -1 if there was none
 * @param volumeFree   free space on the volume, the last measure of the day, or -1 if there was none
 * @param exact        false if the day was restored from the files that are there, without the deleted ones
 */
public record DayInfo(
        LocalDate date,
        long addedFiles, long addedBytes,
        long removedFiles, long removedBytes,
        long files, long bytes,
        long volumeTotal, long volumeFree,
        boolean exact) {
}
