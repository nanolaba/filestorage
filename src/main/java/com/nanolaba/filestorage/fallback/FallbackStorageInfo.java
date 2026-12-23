package com.nanolaba.filestorage.fallback;

import com.nanolaba.filestorage.DayInfo;
import com.nanolaba.filestorage.IStorageInfo;
import com.nanolaba.filestorage.StorageException;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.List;
import java.util.TreeMap;

/**
 * The statistics of both storages of a {@link FallbackStorage} added up.
 */
final class FallbackStorageInfo implements IStorageInfo {

    private final IStorageInfo primary;
    private final IStorageInfo previous;

    FallbackStorageInfo(IStorageInfo primary, IStorageInfo previous) {
        this.primary = primary;
        this.previous = previous;
    }

    @Override
    public long getFileCount() throws StorageException {
        return primary.getFileCount() + previous.getFileCount();
    }

    @Override
    public long getTotalSize() throws StorageException {
        return primary.getTotalSize() + previous.getTotalSize();
    }

    @Override
    public Instant getCreated() throws StorageException {
        return earlier(primary.getCreated(), previous.getCreated());
    }

    /**
     * Since when both storages have been walked; {@code null} if one of them never was.
     */
    @Override
    public Instant getLastRebuild() throws StorageException {
        Instant first = primary.getLastRebuild();
        Instant second = previous.getLastRebuild();
        return first == null || second == null ? null : earlier(first, second);
    }

    private static Instant earlier(Instant first, Instant second) {
        return first.isBefore(second) ? first : second;
    }

    @Override
    public ZoneId getZone() {
        return primary.getZone();
    }

    @Override
    public List<DayInfo> getDays(LocalDate from, LocalDate to) throws StorageException {
        TreeMap<LocalDate, DayInfo> days = new TreeMap<>();
        for (DayInfo day : primary.getDays(from, to)) {
            days.put(day.date(), day);
        }
        for (DayInfo day : previous.getDays(from, to)) {
            days.merge(day.date(), day, FallbackStorageInfo::sum);
        }
        return List.copyOf(days.values());
    }

    /**
     * The volume is that of the new storage, where the space is taken, unless it was not measured.
     */
    private static DayInfo sum(DayInfo primary, DayInfo previous) {
        DayInfo volume = primary.volumeTotal() == -1 ? previous : primary;
        return new DayInfo(primary.date(),
                primary.addedFiles() + previous.addedFiles(), primary.addedBytes() + previous.addedBytes(),
                primary.removedFiles() + previous.removedFiles(), primary.removedBytes() + previous.removedBytes(),
                primary.files() + previous.files(), primary.bytes() + previous.bytes(),
                volume.volumeTotal(), volume.volumeFree(), primary.exact() && previous.exact());
    }
}
