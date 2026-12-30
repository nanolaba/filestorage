package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.DayInfo;
import com.nanolaba.filestorage.FileTail;
import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.IStorageInfo;
import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileNotFoundException;
import com.nanolaba.filestorage.util.FirstBytesOutputStream;
import com.nanolaba.filestorage.util.IdLocks;
import com.nanolaba.filestorage.util.Sha256;
import com.nanolaba.logging.LOG;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.RandomAccessFile;
import java.io.SequenceInputStream;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Properties;
import java.util.UUID;

/**
 * Keeps many small files, of up to 1 MB by default, in a few large ones, where a {@link FileStorage} would make a file of
 * a disk block and more for each: for thumbnails, signatures, letters or JSON, with any ids. Larger files go to
 * {@link #setLargeStorage another storage}.
 * <pre>
 * &lt;root&gt;/000001.pack   a segment: the files one after another, 256 MB of them
 * &lt;root&gt;/000001.idx    the list of what is in it, to open the storage quickly
 * &lt;root&gt;/000002.pack   the last segment, where the files are saved
 * </pre>
 * A save, a {@link #delete} and a commit add an entry at the end of the last segment; a full segment never changes. An
 * index in memory, of 30 to 60 bytes for a file and as much again for one in the last segment, knows where each file is,
 * so a read opens one segment and reads one place in it. The whole content is in memory while it is saved or read, and its checksum is checked every time: a
 * damaged file is a {@link com.nanolaba.filestorage.StorageFileDamagedException}, until it is saved again.
 * <p>
 * The space of deleted and replaced files is given back by {@link #rebuild()}, which the application calls when it likes,
 * say every night; nothing calls it by itself.
 * <p>
 * <b>Only one {@code PackStorage} can open a root.</b> {@link #init()} locks it and {@link #close()} lets it go.
 * Other processes can read it with a {@link ReadOnlyPackStorage}. A process that dies loses nothing that was saved.
 * The next one reads the last segment again. {@link PackExport} takes files out of a copy of the root, such as a backup.
 * <p>
 * Configure it with the setters and call {@link #init()} before use; before that and after {@link #close()} the other
 * methods throw {@link IllegalStateException}.
 */
public class PackStorage implements IStorage, AutoCloseable {

    /** The key of the version of the format in {@link StorageLayout#FILENAME}. */
    public static final String PACK_FORMAT = "packFormat";
    /** The key that says in {@link StorageLayout#FILENAME} whether there is a storage of the larger files. */
    public static final String LARGE_FILES = "largeFiles";

    private static final String FORMAT = "1";

    private static final int MAX_PACKED_SIZE = 64 * 1024 * 1024;
    private static final int MAX_SEGMENT_SIZE = 1024 * 1024 * 1024;

    PackDisk disk = new PackDisk();

    /**
     * An entry and the index, and the two places a file can be in, change together.
     */
    private final IdLocks locks = new IdLocks();

    private String rootDirectory;
    private int maxPackedSize = 1024 * 1024;
    private int segmentSize = 256 * 1024 * 1024;
    private IStorage largeStorage;
    private boolean syncOnSave = true;
    private boolean createRootDirectory = true;
    private volatile Opened opened;

    /**
     * The storage as {@link #init()} opened it, which later changes of the settings don't touch.
     *
     * @param lock  keeps others out of the root
     * @param large the storage of the larger files, or {@code null}
     */
    private record Opened(Path root, RootLock lock, PackLog log, int maxPackedSize, IStorage large) {
    }

    /**
     * A storage with the defaults: set at least the {@link #setRootDirectory root directory}, then call
     * {@link #init()}.
     */
    public PackStorage() {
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
     * The root directory of the storage; required. It is a directory of its own, not that of another storage.
     *
     * @param rootDirectory the path of the directory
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
     * The size of the largest file that is packed.
     *
     * @return the size in bytes, see {@link #setMaxPackedSize}
     */
    public int getMaxPackedSize() {
        return maxPackedSize;
    }

    /**
     * The size of the largest file that is packed; 1 MB by default. A larger one goes to the
     * {@link #setLargeStorage storage of the larger files} or is refused if there is none. It may be another one every
     * time the storage is opened: the files that are there stay where they are.
     *
     * @param maxPackedSize the size in bytes, up to 64 MB; every save and read of a file takes as much memory
     * @throws IllegalArgumentException if it is not positive or more than 64 MB
     */
    public void setMaxPackedSize(int maxPackedSize) {
        if (maxPackedSize <= 0 || maxPackedSize > MAX_PACKED_SIZE) {
            throw new IllegalArgumentException("The largest packed file must have 1 to " + MAX_PACKED_SIZE + " bytes: "
                    + maxPackedSize);
        }
        this.maxPackedSize = maxPackedSize;
    }

    /**
     * The size at which a segment is full.
     *
     * @return the size in bytes, see {@link #setSegmentSize}
     */
    public int getSegmentSize() {
        return segmentSize;
    }

    /**
     * The size at which a segment is full and the next one begins; 256 MB by default. It may be another one every time
     * the storage is opened. {@link #rebuild()} works on whole segments and needs free space for half of one.
     *
     * @param segmentSize the size in bytes, up to 1 GB
     * @throws IllegalArgumentException if it is not positive or more than 1 GB
     */
    public void setSegmentSize(int segmentSize) {
        if (segmentSize <= 0 || segmentSize > MAX_SEGMENT_SIZE) {
            throw new IllegalArgumentException("The size of a segment must be 1 to " + MAX_SEGMENT_SIZE + " bytes: "
                    + segmentSize);
        }
        this.segmentSize = segmentSize;
    }

    /**
     * The storage of the files that are too large to be packed.
     *
     * @return the storage, or {@code null} if there is none, see {@link #setLargeStorage}
     */
    public IStorage getLargeStorage() {
        return largeStorage;
    }

    /**
     * The storage of the files that are too large to be packed, usually a {@link FileStorage}; without one they are
     * refused. It has a root of its own, can {@link IStorage#stage stage} a file, is initialized before this storage, and
     * nobody else changes it. A file is looked for in the segments first and then there, whatever its size, so the
     * storage may hold files already.
     * <p>
     * The root keeps that there is such a storage, and {@link #init()} refuses to open it without one later on.
     *
     * @param largeStorage the storage of the larger files, or {@code null} to refuse them
     */
    public void setLargeStorage(IStorage largeStorage) {
        this.largeStorage = largeStorage;
    }

    /**
     * Whether a save or a delete returns only once it is on the disk.
     *
     * @return {@code true} if it does, see {@link #setSyncOnSave}
     */
    public boolean isSyncOnSave() {
        return syncOnSave;
    }

    /**
     * Whether a save, a delete or a commit returns only once it is on the disk; on by default. One change is forced at a
     * time. Without it the changes of the last seconds may be lost with the power, but not with the process. The
     * {@link #setLargeStorage storage of the larger files} has a setting of its own.
     *
     * @param syncOnSave {@code true} to force every change to the disk
     */
    public void setSyncOnSave(boolean syncOnSave) {
        this.syncOnSave = syncOnSave;
    }

    /**
     * Whether {@link #init()} creates a missing root directory.
     *
     * @return {@code true} if it does, see {@link #setCreateRootDirectory}
     */
    public boolean isCreateRootDirectory() {
        return createRootDirectory;
    }

    /**
     * Whether {@link #init()} creates a missing root directory. On by default; turn it off where the storage
     * already exists, so a misspelt path fails instead of starting an empty storage.
     *
     * @param createRootDirectory {@code true} to create a missing root, {@code false} to fail
     */
    public void setCreateRootDirectory(boolean createRootDirectory) {
        this.createRootDirectory = createRootDirectory;
    }

    /**
     * Opens the storage in the root directory and locks it: creates the directory if it is missing and {@link
     * #setCreateRootDirectory allowed}, and reads the lists of the segments into memory. After a process that died, the
     * last segment is read whole, and a save that was cut off is dropped.
     *
     * @throws StorageException if the root directory is not set, is missing and may not be created or can't be, is open
     *                          already, holds another storage or can't be read, or if it keeps its larger files in
     *                          another storage and none is set
     */
    public synchronized void init() throws StorageException {
        Path root = StorageRoot.open(rootDirectory, createRootDirectory);
        try {
            Properties kept = StorageRoot.format(root);
            check(root, kept, largeStorage);
            RootLock lock = RootLock.take(root, disk);
            if (lock == null) {
                throw new StorageException("The storage in " + root + " is open already, in this process or another: a "
                        + "PackStorage has one instance for each root", null);
            }
            try {
                keepFormat(root, kept);
                opened = new Opened(root, lock, new PackLog(root, disk, segmentSize, syncOnSave), maxPackedSize,
                        largeStorage);
            } catch (IOException | RuntimeException e) {
                lock.close();
                throw e;
            }
        } catch (IOException | DirectoryIteratorException e) {
            throw new StorageException("Can't open the storage in " + root, e, null);
        }
    }

    static void check(Path root, Properties kept, IStorage largeStorage) throws StorageException {
        if (kept == null) {
            return;
        }
        if (!FORMAT.equals(kept.getProperty(PACK_FORMAT))) {
            throw new StorageException("The storage in " + root + " is not a PackStorage of format " + FORMAT
                    + ", see its " + StorageLayout.FILENAME, null);
        }
        if (largeStorage == null && Boolean.parseBoolean(kept.getProperty(LARGE_FILES))) {
            throw new StorageException("The storage in " + root + " keeps its larger files in another storage (see "
                    + StorageLayout.FILENAME + "): set it as the largeStorage", null);
        }
    }

    /**
     * Forced to the disk also without {@link #setSyncOnSave sync on save}: the segments are refused if it is lost.
     */
    private void keepFormat(Path root, Properties kept) throws IOException {
        Properties format = new Properties();
        format.setProperty(PACK_FORMAT, FORMAT);
        format.setProperty(LARGE_FILES, String.valueOf(largeStorage != null));
        if (!format.equals(kept)) {
            StorageLayout.store(root, format);
            try (RandomAccessFile file = new RandomAccessFile(root.resolve(StorageLayout.FILENAME).toFile(), "rw")) {
                disk.force(file);
            }
            disk.directorySync.force(root);
        }
    }

    /**
     * Writes what is not on the disk yet, closes the files and lets the root go. A {@link StagedSave} that is not
     * committed is lost. Does nothing if the storage is not open; {@link #init()} opens it again. The
     * {@link #setLargeStorage storage of the larger files} is not closed.
     */
    @Override
    public synchronized void close() {
        Opened storage = opened;
        opened = null;
        if (storage != null) {
            try (RootLock ignored = storage.lock()) {
                storage.log().close();
            } catch (IOException e) {
                LOG.warn(e, "Can't write the last files of the storage in {} to the disk", storage.root());
            }
        }
    }

    private Opened opened() {
        Opened storage = opened;
        if (storage == null) {
            throw new IllegalStateException("The PackStorage is not open: init() was not called, or close() was");
        }
        return storage;
    }

    private static StorageException cantSave(Long id, IOException e) {
        return new StorageException("Can't save file for id '" + id + "'", e, id);
    }

    /**
     * {@inheritDoc}
     *
     * @throws StorageException also if the content is longer than {@link #setMaxPackedSize allowed} and there is no
     *                          {@link #setLargeStorage storage for it}
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws IllegalStateException if the storage is not open
     */
    @Override
    public SaveResult save(Long id, InputStream in) throws StorageException {
        try (StagedSave staged = receive(id, in)) {
            staged.commit();
            return staged.getResult();
        }
    }

    /**
     * {@inheritDoc}
     * <p>
     * A content that is too long to be packed is written to a temporary file in the root and then to the
     * {@link #setLargeStorage storage of the larger files}.
     *
     * @throws StorageException also if the content is longer than {@link #setMaxPackedSize allowed} and there is no
     *                          {@link #setLargeStorage storage for it}
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws IllegalStateException if the storage is not open
     */
    @Override
    public SaveResult write(Long id, ContentWriter writer) throws StorageException {
        Objects.requireNonNull(id, "id");
        Opened storage = opened();
        try {
            if (storage.large() == null) {
                FirstBytesOutputStream content = new FirstBytesOutputStream(storage.maxPackedSize() + 1);
                writer.writeTo(content);
                return save(id, new ByteArrayInputStream(content.toByteArray()));
            }
            SpillOutputStream content = new SpillOutputStream(storage.maxPackedSize(),
                    storage.root().resolve(UUID.randomUUID() + PackSegment.TEMP_SUFFIX));
            try {
                writer.writeTo(content);
                return save(id, content.content());
            } finally {
                content.delete();
            }
        } catch (IOException e) {
            throw cantSave(id, e);
        }
    }

    /**
     * {@inheritDoc}
     * <p>
     * A content that is packed is written to the last segment, and {@link StagedSave#commit()} adds a short entry; until
     * then {@link #rebuild()} leaves that segment alone.
     *
     * @throws StorageException also if the content is longer than {@link #setMaxPackedSize allowed} and there is no
     *                          {@link #setLargeStorage storage for it}
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws IllegalStateException if the storage is not open
     */
    @Override
    public StagedSave stage(Long id, InputStream in) throws StorageException {
        Received received = receive(id, in);
        try {
            received.write();
        } catch (IOException e) {
            throw cantSave(id, e);
        }
        return received;
    }

    /**
     * Reads an input: into memory if it can be packed, into the storage of the larger files if not.
     */
    private Received receive(Long id, InputStream in) throws StorageException {
        try (in) {
            Objects.requireNonNull(id, "id");
            Opened storage = opened();
            byte[] content = in.readNBytes(storage.maxPackedSize() + 1);
            if (content.length <= storage.maxPackedSize()) {
                return new Small(storage, id, content);
            }
            if (storage.large() != null) {
                // It closes the input too, and stages nothing if that fails.
                return new Large(storage, id, storage.large().stage(id,
                        new SequenceInputStream(new ByteArrayInputStream(content), in)));
            }
            throw new StorageException("The content for id '" + id + "' is longer than " + storage.maxPackedSize()
                    + " bytes, and there is no largeStorage for it", id);
        } catch (IOException e) {
            throw cantSave(id, e);
        }
    }

    /**
     * A new version of a file that is not current yet.
     */
    private abstract class Received implements StagedSave {

        final Opened storage;
        final Long id;
        private final SaveResult result;
        private boolean committed;
        private boolean discarded;

        Received(Opened storage, Long id, SaveResult result) {
            this.storage = storage;
            this.id = id;
            this.result = result;
        }

        /**
         * Writes the version without making it current.
         */
        abstract void write() throws IOException;

        /**
         * Makes the version current; the caller holds the lock of the id.
         */
        abstract void makeCurrent() throws IOException, StorageException;

        /**
         * The version is current or will never be.
         */
        abstract void release();

        @Override
        public SaveResult getResult() {
            return result;
        }

        @Override
        public void commit() throws StorageException {
            if (committed || discarded) {
                throw new IllegalStateException("The file for id '" + id + "' is "
                        + (committed ? "committed" : "discarded") + " already");
            }
            locks.withLock(id, () -> {
                try {
                    makeCurrent();
                } catch (IOException e) {
                    throw cantSave(id, e);
                }
                return null;
            });
            committed = true;
            release();
        }

        @Override
        public void discard() {
            if (!committed && !discarded) {
                discarded = true;
                release();
            }
        }
    }

    /**
     * A version that is packed.
     */
    private final class Small extends Received {

        private byte[] content;
        private PackLocation place;

        Small(Opened storage, Long id, byte[] content) {
            super(storage, id, new SaveResult(content.length, Sha256.hex(content)));
            this.content = content;
        }

        @Override
        void write() throws IOException {
            place = storage.log().stage(id, content);
            content = null; // a transaction may stage many files
        }

        @Override
        void makeCurrent() throws IOException {
            if (place == null) {
                storage.log().save(id, content);
            } else {
                storage.log().commit(id, place);
            }
            if (storage.large() != null) {
                try {
                    storage.large().delete(id);
                } catch (StorageException | RuntimeException e) {
                    LOG.warn(e, "Can't delete the previous version of the file {} from the storage of the larger files; "
                            + "the new one hides it", id);
                }
            }
        }

        @Override
        void release() {
            storage.log().release(place);
        }
    }

    /**
     * A version that is staged in the storage of the larger files.
     */
    private final class Large extends Received {

        private final StagedSave staged;

        Large(Opened storage, Long id, StagedSave staged) {
            super(storage, id, staged.getResult());
            this.staged = staged;
        }

        @Override
        void write() {
            // It is written.
        }

        /**
         * The previous version hides it until its own entry is deleted.
         */
        @Override
        void makeCurrent() throws IOException, StorageException {
            staged.commit();
            storage.log().delete(id);
        }

        @Override
        void release() {
            staged.discard();
        }
    }

    /**
     * Looks for a file in both places.
     *
     * @param <T> what is found, or {@code null}
     */
    private interface Look<T> {
        T look(Opened storage) throws StorageException;
    }

    /**
     * A file that shrinks between the look at the segments and the one at the other storage is seen in neither: under its
     * lock it stays where it is.
     */
    private <T> T find(Long id, Look<T> look) throws StorageException {
        Objects.requireNonNull(id, "id");
        Opened storage = opened();
        T found = look.look(storage);
        return found != null ? found : locks.withLock(id, () -> look.look(storage));
    }

    /**
     * What a look at the storage of the larger files gives, or {@code null} if the file is not there either.
     */
    private static <T> T findLarge(Opened storage, LargeLook<T> look) throws StorageException {
        if (storage.large() == null) {
            return null;
        }
        try {
            return look.look(storage.large());
        } catch (StorageFileNotFoundException e) {
            return null;
        }
    }

    /**
     * A look at the storage of the larger files, which throws if there is no such file.
     */
    private interface LargeLook<T> {
        T look(IStorage large) throws StorageException;
    }

    private static <T> T orNotFound(Long id, T found) throws StorageFileNotFoundException {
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
     * The content of a packed file is in memory when the method returns.
     *
     * @throws com.nanolaba.filestorage.StorageFileDamagedException if the packed file is not what was saved
     * @throws IllegalStateException if the storage is not open
     */
    @Override
    public InputStream readAsStream(Long id) throws StorageException {
        return orNotFound(id, find(id, storage -> {
            byte[] content = storage.log().read(id);
            return content != null ? new ByteArrayInputStream(content)
                    : findLarge(storage, large -> large.readAsStream(id));
        }));
    }

    /**
     * {@inheritDoc}
     *
     * @throws com.nanolaba.filestorage.StorageFileDamagedException if the packed file is not what was saved
     * @throws UnsupportedOperationException if the file is in the {@link #setLargeStorage storage of the larger files},
     *                                       and that one can't read the end of a file alone
     * @throws IllegalStateException if the storage is not open
     */
    @Override
    public FileTail readTail(Long id, int maxBytes) throws StorageException {
        return orNotFound(id, find(id, storage -> {
            byte[] content = storage.log().read(id);
            return content != null ? new FileTail(content.length, Arrays.copyOfRange(content,
                    content.length - Math.min(maxBytes, content.length), content.length))
                    : findLarge(storage, large -> large.readTail(id, maxBytes));
        }));
    }

    /**
     * {@inheritDoc}
     * <p>
     * Known from the index for a packed file.
     *
     * @throws IllegalStateException if the storage is not open
     */
    @Override
    public long size(Long id) throws StorageException {
        Long size = find(id, storage -> {
            PackLocation place = storage.log().index().get(id);
            if (place != null) {
                return (long) place.length();
            }
            Long large = findLarge(storage, other -> other.size(id));
            return large == null || large == 0 ? null : large;
        });
        return size == null ? 0 : size;
    }

    /**
     * {@inheritDoc}
     * <p>
     * A damaged file exists.
     *
     * @throws IllegalStateException if the storage is not open
     */
    @Override
    public boolean isExists(Long id) throws StorageException {
        return find(id, storage -> storage.log().index().get(id) != null
                || Boolean.TRUE.equals(findLarge(storage, large -> large.isExists(id))) ? Boolean.TRUE : null) != null;
    }

    /**
     * {@inheritDoc}
     *
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws IllegalStateException if the storage is not open
     */
    @Override
    public void delete(Long id) throws StorageException {
        Objects.requireNonNull(id, "id");
        Opened storage = opened();
        locks.withLock(id, () -> {
            // First where the file is hidden, if it is in both: it would be back otherwise.
            if (storage.large() != null) {
                storage.large().delete(id);
            }
            try {
                storage.log().delete(id);
            } catch (IOException e) {
                throw new StorageException("Can't delete file for id '" + id + "'", e, id);
            }
            return null;
        });
    }

    /**
     * {@inheritDoc}
     * <p>
     * The ids of the packed files are copied first, 8 bytes for each.
     *
     * @throws UnsupportedOperationException if the {@link #setLargeStorage storage of the larger files} can't list its
     *                                       files
     * @throws IllegalStateException if the storage is not open
     */
    @Override
    public void forEachId(IdAction action) throws StorageException {
        Opened storage = opened();
        long[] packed = storage.log().index().ids();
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
     * Gives back the space of deleted and replaced files, while the application works: the files of every segment that is
     * more than half garbage are copied to the last one, and the segment is deleted. Then calls {@code rebuild()} of the
     * {@link #setLargeStorage storage of the larger files}.
     * <p>
     * A segment with a damaged file, or with a staged one that is neither committed nor discarded, is left as it is. Don't
     * back up the root meanwhile: a file could move from a segment that is not copied yet to one that is.
     *
     * @throws StorageException if the files can't be read or copied; nothing is lost then
     * @throws IllegalStateException if the storage is not open
     */
    @Override
    public void rebuild() throws StorageException {
        Opened storage = opened();
        try {
            storage.log().compact(locks);
        } catch (IOException e) {
            throw new StorageException("Can't compact the storage in " + storage.root(), e, null);
        }
        if (storage.large() != null) {
            storage.large().rebuild();
        }
    }

    /**
     * {@inheritDoc}
     * <p>
     * The files and the bytes of the packed files are known from the index; those of the {@link #setLargeStorage storage
     * of the larger files} are added. There is no history: every day since the creation of this storage has the files
     * there are now, with {@link DayInfo#exact()} false.
     *
     * @throws IllegalStateException if the storage is not open
     */
    @Override
    public IStorageInfo getStorageInfo() throws StorageException {
        return new Info(opened());
    }

    private static final class Info extends CountedInfo {

        private final Opened storage;

        Info(Opened storage) {
            super(storage.root());
            this.storage = storage;
        }

        @Override
        public long getFileCount() throws StorageException {
            return storage.log().index().size()
                    + (storage.large() == null ? 0 : storage.large().getStorageInfo().getFileCount());
        }

        @Override
        public long getTotalSize() throws StorageException {
            return storage.log().index().bytes()
                    + (storage.large() == null ? 0 : storage.large().getStorageInfo().getTotalSize());
        }

        @Override
        public List<DayInfo> getDays(LocalDate from, LocalDate to) throws StorageException {
            return days(from, to, getFileCount(), getTotalSize());
        }
    }
}
