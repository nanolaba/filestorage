package com.nanolaba.filestorage.util;

import com.nanolaba.filestorage.DayInfo;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * The records of all days of a storage, with the time of its creation, the first day that is known exactly and the
 * opening balance (files counted before the first walk of the storage). Not thread-safe.
 * <p>
 * For the storages of this library; not a part of their API.
 */
public final class DayHistory {

    private final TreeMap<LocalDate, DayRecord> days = new TreeMap<>();
    private final LocalDate firstExactDay;
    private final ZoneId zone;
    private Instant created;
    private long openingFiles;
    private long openingBytes;

    /**
     * @param firstExactDay the first day whose records count the deleted versions too; null if there is none
     */
    public DayHistory(Instant created, LocalDate firstExactDay, ZoneId zone) {
        this.created = created;
        this.firstExactDay = firstExactDay;
        this.zone = zone;
    }

    public Instant created() {
        return created;
    }

    /** Moves the creation time back to {@code earliest}; a later time is ignored. */
    public void lowerCreated(Instant earliest) {
        if (earliest.isBefore(created)) {
            created = earliest;
        }
    }

    public LocalDate firstExactDay() {
        return firstExactDay;
    }

    public ZoneId zone() {
        return zone;
    }

    public long openingFiles() {
        return openingFiles;
    }

    public long openingBytes() {
        return openingBytes;
    }

    public void setOpening(long files, long bytes) {
        openingFiles = files;
        openingBytes = bytes;
    }

    public SortedMap<LocalDate, DayRecord> days() {
        return Collections.unmodifiableSortedMap(days);
    }

    public void put(LocalDate day, DayRecord record) {
        days.put(day, record);
    }

    /**
     * Drops the records of the days after {@code day}, as a clock that ran ahead left them.
     */
    public void removeAfter(LocalDate day) {
        days.tailMap(day, false).clear();
    }

    public void apply(DayChanges changes) {
        changes.days().forEach((day, delta) -> days.merge(day, delta, DayRecord::plus));
    }

    /**
     * Sets {@code kept} of every day to what the walk measured plus what changed since it began; {@code gone},
     * {@code removed} and the volume stay. The opening balance is spent.
     */
    public void replaceKept(DayChanges measured, DayChanges sinceWalk) {
        TreeMap<LocalDate, DayRecord> all = new TreeMap<>(days);
        measured.days().keySet().forEach(day -> all.putIfAbsent(day, DayRecord.EMPTY));
        sinceWalk.days().keySet().forEach(day -> all.putIfAbsent(day, DayRecord.EMPTY));
        days.clear();
        all.forEach((day, record) -> {
            DayRecord m = measured.days().getOrDefault(day, DayRecord.EMPTY);
            DayRecord s = sinceWalk.days().getOrDefault(day, DayRecord.EMPTY);
            days.put(day, record.withKept(m.keptFiles() + s.keptFiles(), m.keptBytes() + s.keptBytes()));
        });
        openingFiles = 0;
        openingBytes = 0;
    }

    public long files(DayChanges pending) {
        long sum = openingFiles;
        for (DayRecord record : with(pending).values()) {
            sum += record.keptFiles();
        }
        return Math.max(0, sum);
    }

    public long bytes(DayChanges pending) {
        long sum = openingBytes;
        for (DayRecord record : with(pending).values()) {
            sum += record.keptBytes();
        }
        return Math.max(0, sum);
    }

    /**
     * The days from {@code from} to {@code to}, cut to the creation of the storage and to {@code today}. The days
     * before {@code from} still count in the totals.
     */
    public List<DayInfo> days(LocalDate from, LocalDate to, LocalDate today, DayChanges pending) {
        SortedMap<LocalDate, DayRecord> all = with(pending);
        LocalDate createdDay = created.atZone(zone).toLocalDate();
        LocalDate start = all.isEmpty() || createdDay.isBefore(all.firstKey()) ? createdDay : all.firstKey();
        LocalDate end = to.isBefore(today) ? to : today;
        LocalDate shown = from.isAfter(createdDay) ? from : createdDay;
        List<DayInfo> result = new ArrayList<>();
        long files = openingFiles;
        long bytes = openingBytes;
        for (LocalDate day = start; !day.isAfter(end); day = day.plusDays(1)) {
            DayRecord r = all.getOrDefault(day, DayRecord.EMPTY);
            long addedFiles = Math.max(0, r.keptFiles()) + Math.max(0, r.goneFiles());
            long addedBytes = Math.max(0, r.keptBytes()) + Math.max(0, r.goneBytes());
            files = Math.max(0, files + addedFiles - r.removedFiles());
            bytes = Math.max(0, bytes + addedBytes - r.removedBytes());
            if (!day.isBefore(shown)) {
                result.add(new DayInfo(day, addedFiles, addedBytes, r.removedFiles(), r.removedBytes(), files, bytes,
                        r.volumeTotal(), r.volumeFree(), firstExactDay != null && !day.isBefore(firstExactDay)));
            }
        }
        return result;
    }

    public DayHistory copy() {
        DayHistory copy = new DayHistory(created, firstExactDay, zone);
        copy.days.putAll(days);
        copy.openingFiles = openingFiles;
        copy.openingBytes = openingBytes;
        return copy;
    }

    private SortedMap<LocalDate, DayRecord> with(DayChanges pending) {
        if (pending.isEmpty()) {
            return days;
        }
        DayHistory copy = copy();
        copy.apply(pending);
        return copy.days;
    }
}
