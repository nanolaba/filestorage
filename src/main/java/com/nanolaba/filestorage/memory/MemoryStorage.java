package com.nanolaba.filestorage.memory;

import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.IStorageInfo;
import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileNotFoundException;
import com.nanolaba.filestorage.util.Sha256;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Keeps the files in memory: for tests and for data that need not outlive the process.
 */
public class MemoryStorage implements IStorage {

    private final Map<Long, byte[]> data = new ConcurrentHashMap<>();
    private final AtomicLong totalSize = new AtomicLong();

    private final IStorageInfo storageInfo = new IStorageInfo() {
        @Override
        public long getFileCount() throws StorageException {
            return data.size();
        }

        @Override
        public long getTotalSize() throws StorageException {
            return totalSize.get();
        }
    };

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
                // The size changes in the same atomic step as the map, so concurrent saves of one id can't skew it.
                data.compute(id, (key, previous) -> {
                    totalSize.addAndGet(value.length - (previous == null ? 0L : previous.length));
                    return value;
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
        byte[] value = data.get(Objects.requireNonNull(id, "id"));
        if (value == null) {
            throw new StorageFileNotFoundException(id);
        }
        return value;
    }

    @Override
    public void delete(Long id) throws StorageException {
        data.computeIfPresent(Objects.requireNonNull(id, "id"), (key, previous) -> {
            totalSize.addAndGet(-previous.length);
            return null;
        });
    }

    @Override
    public long size(Long id) throws StorageException {
        byte[] value = data.get(Objects.requireNonNull(id, "id"));
        return value == null ? 0L : value.length;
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
