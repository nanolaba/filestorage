package com.nanolaba.filestorage.util;

import java.time.LocalDate;
import java.util.Collections;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * Changes of the day records not yet written anywhere: what saves and deletes did, and the volume measures. Not
 * thread-safe.
 * <p>
 * For the storages of this library; not a part of their API.
 */
public final class DayChanges {

    private final TreeMap<LocalDate, DayRecord> days = new TreeMap<>();

    /** A version of {@code bytes} bytes saved on {@code day}. */
    public void saved(LocalDate day, long bytes) {
        add(day, new DayRecord(1, bytes, 0, 0, 0, 0, -1, -1));
    }

    /** A version saved on {@code versionDay} deleted or replaced on {@code today}. */
    public void removed(LocalDate today, LocalDate versionDay, long bytes) {
        add(versionDay, new DayRecord(-1, -bytes, 1, bytes, 0, 0, -1, -1));
        add(today, new DayRecord(0, 0, 0, 0, 1, bytes, -1, -1));
    }

    public void volume(LocalDate day, long total, long free) {
        add(day, new DayRecord(0, 0, 0, 0, 0, 0, total, free));
    }

    public void addAll(DayChanges other) {
        other.days.forEach(this::add);
    }

    public boolean isEmpty() {
        return days.isEmpty();
    }

    public SortedMap<LocalDate, DayRecord> days() {
        return Collections.unmodifiableSortedMap(days);
    }

    private void add(LocalDate day, DayRecord delta) {
        days.merge(day, delta, DayRecord::plus);
    }
}
