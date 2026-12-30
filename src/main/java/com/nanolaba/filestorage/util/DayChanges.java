package com.nanolaba.filestorage.util;

import java.time.LocalDate;
import java.util.Collections;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * Changes of the day records not yet written anywhere: what saves and deletes did, and the volume measures. Not
 * thread-safe.
 * <p>
 * Used by the storages of this library; not part of its API, and may change in any release.
 */
public final class DayChanges {

    private final TreeMap<LocalDate, DayRecord> days = new TreeMap<>();

    /**
     * No changes yet.
     */
    public DayChanges() {
    }

    /**
     * A version of {@code bytes} bytes saved on {@code day}.
     *
     * @param day   the day of the save
     * @param bytes the size of the version
     */
    public void saved(LocalDate day, long bytes) {
        saved(day, 1, bytes);
    }

    /**
     * Several versions saved on {@code day}.
     *
     * @param day   the day of the saves
     * @param files the number of versions
     * @param bytes their size
     */
    public void saved(LocalDate day, long files, long bytes) {
        add(day, new DayRecord(files, bytes, 0, 0, 0, 0, -1, -1));
    }

    /**
     * A version saved on {@code versionDay} deleted or replaced on {@code today}.
     *
     * @param today      the day of the delete or the replace
     * @param versionDay the day the version counts on
     * @param bytes      the size of the version
     */
    public void removed(LocalDate today, LocalDate versionDay, long bytes) {
        add(versionDay, new DayRecord(-1, -bytes, 1, bytes, 0, 0, -1, -1));
        add(today, new DayRecord(0, 0, 0, 0, 1, bytes, -1, -1));
    }

    /**
     * A measure of the volume on {@code day}; a later measure of the same day replaces it.
     *
     * @param day   the day of the measure
     * @param total the size of the volume
     * @param free  the free space on the volume
     */
    public void volume(LocalDate day, long total, long free) {
        add(day, new DayRecord(0, 0, 0, 0, 0, 0, total, free));
    }

    /**
     * Adds the changes of another set to these.
     *
     * @param other the changes to add
     */
    public void addAll(DayChanges other) {
        other.days.forEach(this::add);
    }

    /**
     * Whether there is no change.
     *
     * @return {@code true} if nothing was added
     */
    public boolean isEmpty() {
        return days.isEmpty();
    }

    /**
     * The changes by day.
     *
     * @return an unmodifiable view of the changes, as records to add, oldest first
     */
    public SortedMap<LocalDate, DayRecord> days() {
        return Collections.unmodifiableSortedMap(days);
    }

    private void add(LocalDate day, DayRecord delta) {
        days.merge(day, delta, DayRecord::plus);
    }
}
