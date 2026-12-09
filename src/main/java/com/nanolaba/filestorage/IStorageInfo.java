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
     *
     * @return the number of stored files
     * @throws StorageException if the statistics can't be read
     */
    long getFileCount() throws StorageException;

    /**
     * The total size of the files now.
     *
     * @return the total size in bytes, as the storage keeps the files
     * @throws StorageException if the statistics can't be read
     */
    long getTotalSize() throws StorageException;

    /**
     * When the storage was created. It only moves back: a walk of the storage can find files older than it.
     *
     * @return the time of creation
     * @throws StorageException if the statistics can't be read
     */
    Instant getCreated() throws StorageException;

    /**
     * When the storage was last walked to recount its files, or null if it never was.
     *
     * @return the start of the last finished walk, or {@code null}
     * @throws StorageException if the statistics can't be read
     */
    Instant getLastRebuild() throws StorageException;

    /**
     * The time zone that decides where a day begins and ends.
     *
     * @return the zone of the days
     */
    ZoneId getZone();

    /**
     * One record for every day from the later of {@code from} and the day of creation to the earlier of {@code to}
     * and today, in order, without gaps. Today includes the changes not yet written to disk. The values derived
     * from the records are never negative, though until the next walk of the storage they can be a little off for
     * versions saved around midnight.
     *
     * @param from the first day wanted
     * @param to   the last day wanted, included
     * @return the records of the days, oldest first; empty if no day is in the range
     * @throws StorageException if the statistics can't be read
     */
    List<DayInfo> getDays(LocalDate from, LocalDate to) throws StorageException;
}
