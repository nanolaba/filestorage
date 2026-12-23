package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.DayInfo;
import com.nanolaba.filestorage.IStorageInfo;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.util.DayChanges;
import com.nanolaba.filestorage.util.DayHistory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.List;

/**
 * The statistics of a storage that counts its files on every call and keeps no history: every day since its creation
 * has the files there are now.
 */
abstract class CountedInfo implements IStorageInfo {

    private final Path root;

    CountedInfo(Path root) {
        this.root = root;
    }

    @Override
    public Instant getCreated() throws StorageException {
        try {
            return Files.getLastModifiedTime(root.resolve(StorageLayout.FILENAME)).toInstant();
        } catch (IOException e) {
            throw new StorageException("Can't read when the storage in " + root + " was created", e, null);
        }
    }

    @Override
    public Instant getLastRebuild() {
        return null;
    }

    @Override
    public ZoneId getZone() {
        return ZoneId.systemDefault();
    }

    /**
     * The files as the opening balance of a history without days.
     */
    List<DayInfo> days(LocalDate from, LocalDate to, long files, long bytes) throws StorageException {
        DayHistory history = new DayHistory(getCreated(), null, getZone());
        history.setOpening(files, bytes);
        return history.days(from, to, LocalDate.now(), new DayChanges());
    }
}
