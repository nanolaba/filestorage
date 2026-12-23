package com.nanolaba.filestorage.memory;

import com.nanolaba.filestorage.DayInfo;
import com.nanolaba.filestorage.FileTail;
import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.IStorageInfo;
import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileNotFoundException;
import com.nanolaba.filestorage.util.DayChanges;
import com.nanolaba.filestorage.util.DayHistory;
import com.nanolaba.filestorage.util.Sha256;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Keeps the files in memory: for tests and for data that need not outlive the process.
 */
public class MemoryStorage implements IStorage {

    private record Entry(byte[] data, LocalDate day) {
    }

    private final Map<Long, Entry> data = new ConcurrentHashMap<>();

    private final Object historyLock = new Object();
    private volatile Clock clock = Clock.systemDefaultZone();
    // Guarded by historyLock. Changes are applied inside the map's compute, so the history follows the map exactly.
    private DayHistory history = newHistory();

    private final IStorageInfo storageInfo = new IStorageInfo() {
        @Override
        public long getFileCount() {
            synchronized (historyLock) {
                return history.files(new DayChanges());
            }
        }

        @Override
        public long getTotalSize() {
            synchronized (historyLock) {
                return history.bytes(new DayChanges());
            }
        }

        @Override
        public Instant getCreated() {
            synchronized (historyLock) {
                return history.created();
            }
        }

        @Override
        public Instant getLastRebuild() {
            return null;
        }

        @Override
        public ZoneId getZone() {
            return clock.getZone();
        }

        @Override
        public List<DayInfo> getDays(LocalDate from, LocalDate to) {
            synchronized (historyLock) {
                return history.days(from, to, LocalDate.now(clock), new DayChanges());
            }
        }
    };

    /**
     * An empty storage, created now by the clock of the system, whose days are those of the system zone.
     */
    public MemoryStorage() {
    }

    private DayHistory newHistory() {
        Instant created = clock.instant();
        return new DayHistory(created, created.atZone(clock.getZone()).toLocalDate(), clock.getZone());
    }

    /**
     * Sets the clock that dates the files and gives the time zone of the days. The storage counts its creation from
     * the moment of this call and forgets what it kept before, so set it before saving anything; for tests.
     *
     * @param clock the clock and the zone of the statistics
     * @throws NullPointerException if it is {@code null}
     */
    public void setClock(Clock clock) {
        synchronized (historyLock) {
            this.clock = Objects.requireNonNull(clock, "clock");
            history = newHistory();
        }
    }

    private void record(DayChanges changes) {
        synchronized (historyLock) {
            history.apply(changes);
        }
    }

    @Override
    public void rebuild() throws StorageException {
        // The counts are exact at all times.
    }

    @Override
    public SaveResult save(Long id, InputStream in) throws StorageException {
        try (StagedSave staged = stage(id, in)) {
            staged.commit();
            return staged.getResult();
        }
    }

    @Override
    public SaveResult write(Long id, ContentWriter writer) throws StorageException {
        Objects.requireNonNull(id, "id");
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try {
            writer.writeTo(bytes);
        } catch (IOException e) {
            throw new StorageException("Can't save file", e, id);
        }
        return save(id, new ByteArrayInputStream(bytes.toByteArray()));
    }

    @Override
    public void forEachId(IdAction action) throws StorageException {
        for (Long id : data.keySet()) {
            action.accept(id);
        }
    }

    @Override
    public StagedSave stage(Long id, InputStream in) throws StorageException {
        byte[] value;
        try (in) {
            Objects.requireNonNull(id, "id");
            value = in.readAllBytes();
        } catch (IOException e) {
            throw new StorageException("Can't save file", e, id);
        }
        SaveResult result = new SaveResult(value.length, Sha256.hex(value));
        return new StagedSave() {
            private boolean committed;
            private boolean discarded;

            @Override
            public SaveResult getResult() {
                return result;
            }

            @Override
            public void commit() {
                if (committed || discarded) {
                    throw new IllegalStateException("The file for id '" + id + "' is "
                            + (committed ? "committed" : "discarded") + " already");
                }
                // The history changes in the same atomic step as the map, so concurrent saves of one id can't skew it.
                LocalDate today = LocalDate.now(clock);
                data.compute(id, (key, previous) -> {
                    DayChanges changes = new DayChanges();
                    changes.saved(today, value.length);
                    if (previous != null) {
                        changes.removed(today, previous.day(), previous.data().length);
                    }
                    record(changes);
                    return new Entry(value, today);
                });
                committed = true;
            }

            @Override
            public void discard() {
                if (!committed) {
                    discarded = true;
                }
            }
        };
    }

    @Override
    public void read(Long id, OutputStream out) throws StorageException {
        try {
            out.write(get(id));
        } catch (IOException e) {
            throw new StorageException("Can't read file", e, id);
        }
    }

    @Override
    public InputStream readAsStream(Long id) throws StorageException {
        return new ByteArrayInputStream(get(id));
    }

    private byte[] get(Long id) throws StorageException {
        Entry entry = data.get(Objects.requireNonNull(id, "id"));
        if (entry == null) {
            throw new StorageFileNotFoundException(id);
        }
        return entry.data();
    }

    @Override
    public FileTail readTail(Long id, int maxBytes) throws StorageException {
        byte[] file = get(id);
        return new FileTail(file.length, Arrays.copyOfRange(file, file.length - Math.min(maxBytes, file.length),
                file.length));
    }

    @Override
    public void delete(Long id) throws StorageException {
        LocalDate today = LocalDate.now(clock);
        data.computeIfPresent(Objects.requireNonNull(id, "id"), (key, previous) -> {
            DayChanges changes = new DayChanges();
            changes.removed(today, previous.day(), previous.data().length);
            record(changes);
            return null;
        });
    }

    @Override
    public long size(Long id) throws StorageException {
        Entry entry = data.get(Objects.requireNonNull(id, "id"));
        return entry == null ? 0L : entry.data().length;
    }

    @Override
    public boolean isExists(Long id) throws StorageException {
        return data.containsKey(Objects.requireNonNull(id, "id"));
    }

    @Override
    public IStorageInfo getStorageInfo() throws StorageException {
        return storageInfo;
    }
}
