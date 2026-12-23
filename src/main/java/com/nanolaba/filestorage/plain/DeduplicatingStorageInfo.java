package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.DayInfo;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileDamagedException;

import java.io.IOException;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.List;

/**
 * The statistics of a {@link DeduplicatingStorage}: what its files would take without it, {@link #getReferencedSize()},
 * and what they take, {@link #getTotalSize()}. Every method counts on every call: the methods about files read all
 * references, the methods about contents walk the directory of the contents.
 */
public final class DeduplicatingStorageInfo extends CountedInfo {

    private final DeduplicatingStorage storage;
    private final Path root;
    private final ContentFiles contents;

    DeduplicatingStorageInfo(DeduplicatingStorage storage, Path root, ContentFiles contents) {
        super(root);
        this.storage = storage;
        this.root = root;
        this.contents = contents;
    }

    /**
     * The number of files, that is of ids; copies count each.
     *
     * @return the number of files
     * @throws StorageException if the references can't be listed
     */
    @Override
    public long getFileCount() throws StorageException {
        long[] count = new long[1];
        storage.forEachId(id -> count[0]++);
        return count[0];
    }

    /**
     * The size of all files added up, as if every copy had a content of its own. A file whose reference is damaged has
     * no size.
     *
     * @return the total size of the files in bytes
     * @throws StorageException if the references can't be read
     */
    public long getReferencedSize() throws StorageException {
        long[] size = new long[1];
        storage.forEachId(id -> {
            try {
                size[0] += storage.size(id);
            } catch (StorageFileDamagedException ignored) {
                // Counted as a file, but nobody knows its size.
            }
        });
        return size[0];
    }

    /**
     * The number of different contents, with those that no file refers to any more until
     * {@link DeduplicatingStorage#rebuild()} deletes them.
     *
     * @return the number of stored contents
     * @throws StorageException if the contents can't be listed
     */
    public long getContentCount() throws StorageException {
        try {
            return contents.count();
        } catch (IOException e) {
            throw DeduplicatingStorage.cantList(root, e);
        }
    }

    /**
     * The size of the different contents, each counted once, with those that no file refers to any more until
     * {@link DeduplicatingStorage#rebuild()} deletes them.
     *
     * @return the total size of the stored contents in bytes
     * @throws StorageException if the contents can't be listed
     */
    @Override
    public long getTotalSize() throws StorageException {
        try {
            return contents.size();
        } catch (IOException e) {
            throw DeduplicatingStorage.cantList(root, e);
        }
    }

    /**
     * {@inheritDoc}
     * <p>
     * The storage keeps no history: every day since its creation has the {@link #getFileCount() files} and the
     * {@link #getTotalSize() bytes} there are now, with {@link DayInfo#exact()} false.
     */
    @Override
    public List<DayInfo> getDays(LocalDate from, LocalDate to) throws StorageException {
        return days(from, to, getFileCount(), getTotalSize());
    }
}
