package com.nanolaba.filestorage;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.List;

/**
 * What a storage knows about itself: how many files it holds, how big they are, and how that changed day by day.
 */
public interface IStorageInfo {

    /**
     * The number of files now.
     */
    long getFileCount() throws StorageException;

    /**
     * The total size of the files now.
     */
    long getTotalSize() throws StorageException;

    /**
     * When the storage was created. It only moves back: a walk of the storage can find files older than it.
     */
    Instant getCreated() throws StorageException;

    /**
     * When the storage was last walked to recount its files, or null if it never was.
     */
    Instant getLastRebuild() throws StorageException;

    /**
     * The time zone that decides where a day begins and ends.
     */
    ZoneId getZone();

    /**
     * One record for every day from the later of {@code from} and the day of creation to the earlier of {@code to}
     * and today, in order, without gaps. Today includes the changes not yet written to disk. The values derived
     * from the records are never negative, though until the next walk of the storage they can be a little off for
     * versions saved around midnight.
     */
    List<DayInfo> getDays(LocalDate from, LocalDate to) throws StorageException;
}
