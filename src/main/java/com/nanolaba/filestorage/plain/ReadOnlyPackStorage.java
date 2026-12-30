package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.DayInfo;
import com.nanolaba.filestorage.FileTail;
import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.IStorageInfo;
import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileNotFoundException;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;

/**
 * Reads a {@link PackStorage} while another process writes it. It takes no lock on the root and writes nothing.
 * Before each read it brings its own index up to date from the segments. On a network drive the changes may take
 * longer to show.
 * <p>
 * Set the {@link #setRootDirectory root directory} and, if the writer uses one, a
 * {@link #setLargeStorage storage of the larger files}, then call {@link #init()}. Changes of these settings take
 * effect at the next {@code init()}. If the writer starts using a storage of the larger files later, set one here
 * too and call {@code init()} again.
 */
public class ReadOnlyPackStorage implements IStorage, AutoCloseable {

    PackDisk disk = new PackDisk();

    private String rootDirectory;
    private IStorage largeStorage;
    private volatile Opened opened;

    /**
     * A reader to configure and {@link #init() open}.
     */
    public ReadOnlyPackStorage() {
    }

    /**
     * The root directory of the storage.
     *
     * @return the path of the directory, or {@code null} if it is not set
     */
    public String getRootDirectory() {
        return rootDirectory;
    }

    /**
     * Sets the root directory of the {@link PackStorage} to read.
     *
     * @param rootDirectory the path of the existing directory
     */
    public void setRootDirectory(String rootDirectory) {
        this.rootDirectory = rootDirectory;
    }

    /**
     * Sets the {@link #setRootDirectory root directory} to the absolute path of a {@link File}.
     *
     * @param rootDirectory the directory
     */
    public void setRootDirectoryFile(File rootDirectory) {
        this.rootDirectory = rootDirectory.getAbsolutePath();
    }

    /**
     * The storage of the files that are too large to be packed.
     *
     * @return the storage, or {@code null} if there is none
     */
    public IStorage getLargeStorage() {
        return largeStorage;
    }

    /**
     * Sets a reader of the {@link PackStorage#setLargeStorage larger files} of the writer, usually a
     * {@link ReadOnlyFileStorage}. Open it before this storage.
     *
     * @param largeStorage the reader, or {@code null} if the writer has no such storage
     */
    public void setLargeStorage(IStorage largeStorage) {
        this.largeStorage = largeStorage;
    }

    /**
     * Checks the format and builds the index without creating or changing any file. An empty directory is allowed.
     * Until the writer creates {@code storage.properties}, {@link IStorageInfo#getCreated()} and
     * {@link IStorageInfo#getDays} throw {@link StorageException}.
     *
     * @throws StorageException if the root is not set, is missing, holds another storage or can't be read,
     *                          or a storage of the larger files is needed and none is set
     */
    public synchronized void init() throws StorageException {
        Path root = StorageRoot.open(rootDirectory, false);
        try {
            PackStorage.check(root, StorageRoot.format(root), largeStorage);
            opened = new Opened(root, new PackFollower(root, disk), largeStorage);
        } catch (IOException | DirectoryIteratorException e) {
            throw new StorageException("Can't open the storage in " + root, e, null);
        }
    }

    /**
     * Does nothing. The reader keeps no files open and leaves the storage of the larger files to its owner.
     */
    @Override
    public void close() {
    }

    private Opened opened() {
        Opened storage = opened;
        if (storage == null) {
            throw new IllegalStateException("The ReadOnlyPackStorage is not open: init() was not called");
        }
        return storage;
    }

    /**
     * A look in either place, with {@code null} for a missing file.
     */
    private interface Look<S, T> {
        T look(S storage) throws StorageException;
    }

    private record Opened(Path root, PackFollower log, IStorage large) {

        PackContents refresh(Long id) throws StorageException {
            try {
                return log.refresh();
            } catch (IOException | DirectoryIteratorException e) {
                throw new StorageException("Can't read the storage in " + root, e, id);
            }
        }

        /**
         * The writer may have withdrawn the entry since the check of the log, or deleted the segment, which can happen
         * as often as it compacts. So a failure counts only if it comes again.
         */
        private <T> T lookInLog(Long id, Look<PackContents, T> packed) throws StorageException {
            String before = null;
            while (true) {
                PackContents contents = refresh(id);
                try {
                    return packed.look(contents);
                } catch (StorageException e) {
                    String missing = e.getCause() instanceof NoSuchFileException gone ? gone.getFile() : "";
                    if (missing.equals(before)) {
                        throw e;
                    }
                    before = missing;
                }
            }
        }

        <T> T look(Long id, Look<PackContents, T> packed, Look<IStorage, T> other) throws StorageException {
            T found = lookInLog(id, packed);
            if (found != null || large == null) {
                return found;
            }
            try {
                return other.look(large);
            } catch (StorageFileNotFoundException e) {
                return null;
            }
        }
    }

    /**
     * A file can move from the other storage into a segment between the two looks. Read on and look again then.
     */
    private <T> T find(Long id, Look<PackContents, T> packed, Look<IStorage, T> other) throws StorageException {
        Objects.requireNonNull(id, "id");
        Opened storage = opened();
        T found = storage.look(id, packed, other);
        return found != null || storage.large() == null ? found : storage.look(id, packed, other);
    }

    private <T> T readFile(Long id, Function<byte[], T> packed, Look<IStorage, T> other) throws StorageException {
        T found = find(id, contents -> {
            byte[] content = contents.read(id);
            return content == null ? null : packed.apply(content);
        }, other);
        if (found == null) {
            throw new StorageFileNotFoundException(id);
        }
        return found;
    }

    @Override
    public void read(Long id, OutputStream out) throws StorageException {
        try (InputStream in = readAsStream(id)) {
            in.transferTo(out);
        } catch (IOException e) {
            throw new StorageException("Can't read file for id '" + id + "'", e, id);
        }
    }

    /**
     * {@inheritDoc}
     * <p>
     * A packed file is read and checked in full before the stream is returned.
     *
     * @throws com.nanolaba.filestorage.StorageFileDamagedException if the packed file is damaged
     */
    @Override
    public InputStream readAsStream(Long id) throws StorageException {
        return readFile(id, ByteArrayInputStream::new, large -> large.readAsStream(id));
    }

    /**
     * Reads the end of the file and its size together. A packed file is checked in full.
     *
     * @throws com.nanolaba.filestorage.StorageFileDamagedException if the packed file is damaged
     * @throws IllegalArgumentException if {@code maxBytes} is negative
     * @throws UnsupportedOperationException if the file is in the storage of the larger files and that storage
     *                                       can't read the end of a file alone
     */
    @Override
    public FileTail readTail(Long id, int maxBytes) throws StorageException {
        Objects.requireNonNull(id, "id");
        if (maxBytes < 0) {
            throw new IllegalArgumentException("The number of bytes must not be negative: " + maxBytes);
        }
        return readFile(id, content -> new FileTail(content.length, Arrays.copyOfRange(content,
                content.length - Math.min(maxBytes, content.length), content.length)),
                large -> large.readTail(id, maxBytes));
    }

    @Override
    public long size(Long id) throws StorageException {
        Long size = find(id, contents -> {
            PackLocation place = contents.index.get(id);
            return place == null ? null : (long) place.length();
        }, large -> {
            long length = large.size(id);
            return length == 0 ? null : length;
        });
        return size == null ? 0 : size;
    }

    @Override
    public boolean isExists(Long id) throws StorageException {
        return find(id, contents -> contents.index.get(id) == null ? null : Boolean.TRUE,
                large -> large.isExists(id) ? Boolean.TRUE : null) != null;
    }

    @Override
    public void forEachId(IdAction action) throws StorageException {
        Opened storage = opened();
        long[] packed = storage.refresh(null).index.ids();
        Arrays.sort(packed);
        for (long id : packed) {
            action.accept(id);
        }
        if (storage.large() != null) {
            storage.large().forEachId(id -> {
                if (Arrays.binarySearch(packed, id) < 0) {
                    action.accept(id);
                }
            });
        }
    }

    /**
     * {@inheritDoc}
     * <p>
     * As in {@link PackStorage#getStorageInfo()}, the counts include the larger files and there is no history.
     * The returned object follows the writer too.
     */
    @Override
    public IStorageInfo getStorageInfo() throws StorageException {
        Opened storage = opened();
        return new CountedInfo(storage.root()) {
            @Override
            public long getFileCount() throws StorageException {
                return storage.refresh(null).index.size()
                        + (storage.large() == null ? 0 : storage.large().getStorageInfo().getFileCount());
            }

            @Override
            public long getTotalSize() throws StorageException {
                return storage.refresh(null).index.bytes()
                        + (storage.large() == null ? 0 : storage.large().getStorageInfo().getTotalSize());
            }

            @Override
            public List<DayInfo> getDays(LocalDate from, LocalDate to) throws StorageException {
                return days(from, to, getFileCount(), getTotalSize());
            }
        };
    }

    private UnsupportedOperationException refusal() {
        return new UnsupportedOperationException(rootDirectory == null ? "The storage is read-only"
                : "The storage in " + Path.of(rootDirectory).toAbsolutePath() + " is read-only");
    }

    private UnsupportedOperationException refusal(Long id, InputStream in) {
        try (in) {
            Objects.requireNonNull(id, "id");
        } catch (IOException ignored) {
            // The change is refused anyway.
        }
        return refusal();
    }

    /**
     * Closes the input unread and refuses the save.
     *
     * @param id the id of the file, not {@code null}
     * @param in closed unread
     * @return never returns normally
     * @throws StorageException never
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws UnsupportedOperationException for every non-null id
     */
    @Override
    public SaveResult save(Long id, InputStream in) throws StorageException {
        throw refusal(id, in);
    }

    /**
     * Closes the input unread and refuses to stage a file.
     *
     * @param id the id of the file, not {@code null}
     * @param in closed unread
     * @return never returns normally
     * @throws StorageException never
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws UnsupportedOperationException for every non-null id
     */
    @Override
    public StagedSave stage(Long id, InputStream in) throws StorageException {
        throw refusal(id, in);
    }

    /**
     * Refuses the save without calling the writer.
     *
     * @param id     the id of the file, not {@code null}
     * @param writer not called
     * @return never returns normally
     * @throws StorageException never
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws UnsupportedOperationException for every non-null id
     */
    @Override
    public SaveResult write(Long id, ContentWriter writer) throws StorageException {
        Objects.requireNonNull(id, "id");
        throw refusal();
    }

    /**
     * Refuses to delete even a missing file.
     *
     * @param id the id of the file, not {@code null}
     * @throws StorageException never
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws UnsupportedOperationException for every non-null id
     */
    @Override
    public void delete(Long id) throws StorageException {
        Objects.requireNonNull(id, "id");
        throw refusal();
    }

    /**
     * Leaves compaction to the writer.
     *
     * @throws StorageException never
     * @throws UnsupportedOperationException always
     */
    @Override
    public void rebuild() throws StorageException {
        throw refusal();
    }
}
