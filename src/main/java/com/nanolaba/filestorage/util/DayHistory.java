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
 * Used by the storages of this library; not part of its API, and may change in any release.
 */
public final class DayHistory {

    private final TreeMap<LocalDate, DayRecord> days = new TreeMap<>();
    private final LocalDate firstExactDay;
    private final ZoneId zone;
    private Instant created;
    private long openingFiles;
    private long openingBytes;

    /**
     * A history without records and without an opening balance.
     *
     * @param created       when the storage was created
     * @param firstExactDay the first day whose records count the deleted versions too; null if there is none
     * @param zone          the time zone in which the days begin and end
     */
    public DayHistory(Instant created, LocalDate firstExactDay, ZoneId zone) {
        this.created = created;
        this.firstExactDay = firstExactDay;
        this.zone = zone;
    }

    /**
     * When the storage was created.
     *
     * @return the time of creation
     */
    public Instant created() {
        return created;
    }

    /**
     * Moves the creation time back to {@code earliest}; a later time is ignored.
     *
     * @param earliest the time of the earliest file found
     */
    public void lowerCreated(Instant earliest) {
        if (earliest.isBefore(created)) {
            created = earliest;
        }
    }

    /**
     * The first day whose records count the deleted versions too.
     *
     * @return the day, or {@code null} if there is none
     */
    public LocalDate firstExactDay() {
        return firstExactDay;
    }

    /**
     * The time zone in which the days begin and end.
     *
     * @return the zone
     */
    public ZoneId zone() {
        return zone;
    }

    /**
     * The files of the opening balance: counted before the first walk, as the totals an older version wrote.
     *
     * @return the number of files, see {@link #setOpening}
     */
    public long openingFiles() {
        return openingFiles;
    }

    /**
     * The bytes of the opening balance.
     *
     * @return the number of bytes, see {@link #setOpening}
     */
    public long openingBytes() {
        return openingBytes;
    }

    /**
     * Sets the opening balance: the totals of the files counted before the first walk, which add to the
     * {@code kept} counts of the days until {@link #replaceKept} spends them.
     *
     * @param files the number of files
     * @param bytes their size
     */
    public void setOpening(long files, long bytes) {
        openingFiles = files;
        openingBytes = bytes;
    }

    /**
     * The records by day.
     *
     * @return an unmodifiable view of the records, oldest first
     */
    public SortedMap<LocalDate, DayRecord> days() {
        return Collections.unmodifiableSortedMap(days);
    }

    /**
     * Sets the record of a day, replacing the one it had.
     *
     * @param day    the day
     * @param record its record
     */
    public void put(LocalDate day, DayRecord record) {
        days.put(day, record);
    }

    /**
     * Drops the records of the days after {@code day}, as a clock that ran ahead left them.
     *
     * @param day the last day to keep
     */
    public void removeAfter(LocalDate day) {
        days.tailMap(day, false).clear();
    }

    /**
     * Adds the changes to the records of their days: the counts are added, and a measure of the volume replaces the
     * one the day had.
     *
     * @param changes the changes to add
     */
    public void apply(DayChanges changes) {
        changes.days().forEach((day, delta) -> days.merge(day, delta, DayRecord::plus));
    }

    /**
     * Sets {@code kept} of every day to what the walk measured plus what changed since it began; {@code gone},
     * {@code removed} and the volume stay. The opening balance is spent.
     *
     * @param measured  the stored versions the walk found, by the day of their modification time
     * @param sinceWalk the changes counted since the walk began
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

    /**
     * The number of files now: the opening balance plus the {@code kept} files of every day.
     *
     * @param pending changes not yet in the records, counted as if they were
     * @return the number of files, never negative
     */
    public long files(DayChanges pending) {
        long sum = openingFiles;
        for (DayRecord record : with(pending).values()) {
            sum += record.keptFiles();
        }
        return Math.max(0, sum);
    }

    /**
     * The total size of the files now: the opening balance plus the {@code kept} bytes of every day.
     *
     * @param pending changes not yet in the records, counted as if they were
     * @return the number of bytes, never negative
     */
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
     *
     * @param from    the first day wanted
     * @param to      the last day wanted, included
     * @param today   the current day, after which no day is given
     * @param pending changes not yet in the records, counted as if they were
     * @return one record for every day in the range, oldest first, without gaps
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

    /**
     * A copy of the history, which changes apart from this one.
     *
     * @return the copy
     */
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
