package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.DayInfo;
import com.nanolaba.filestorage.FileTail;
import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.IStorageInfo;
import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileDamagedException;
import com.nanolaba.filestorage.StorageFileNotFoundException;
import com.nanolaba.filestorage.util.DayChanges;
import com.nanolaba.filestorage.util.DayHistory;
import com.nanolaba.filestorage.util.IdLocks;
import com.nanolaba.filestorage.util.Sha256;
import com.nanolaba.logging.LOG;

import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.RandomAccessFile;
import java.nio.channels.Channels;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.FileChannel;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.LockSupport;
import java.util.regex.Pattern;

/**
 * Keeps tiny files, of up to 27 bytes by default, as records of a fixed size in a few large files: a million of them
 * takes 32 MB in 16 files, where a {@link FileStorage} would make a million files of a disk block each. It is made for
 * a small value by the id of a file, such as its hash.
 * <p>
 * The place of a record follows from the id: with the defaults the file with id 1,000,000 is record 16,960 of
 * {@code <root>/15.rec}, which has the ids from 983,040 to 1,048,575. So there is no index to load or to keep, and the
 * ids should be mostly consecutive, as those of a database sequence are: a data file takes up to 2 MB even if it has
 * one record. The space of a deleted file is used again by the same id only. The root keeps the
 * {@link #setRecordSize size of a record} and {@link #setRecordsPerFile their number in a file} in
 * {@link StorageLayout#FILENAME}, and a storage set up otherwise refuses it.
 * <p>
 * A content that doesn't fit into a record is refused with a {@link StorageException}, and the previous version stays.
 * A record is written in place, with a checksum: a reader that meets one half-written reads it again, and one that
 * stays wrong is a {@link StorageFileDamagedException}, until the file is saved again. With
 * {@link #setSyncOnSave sync on save} (the default) a save or a delete returns once it is on the disk.
 * <p>
 * Several instances and processes may use one root: nothing is kept in memory. {@link #getStorageInfo()} counts the
 * records on every call; no history by day is kept.
 * <p>
 * Configure it with the setters and call {@link #init()} before use; the other methods throw
 * {@link IllegalStateException} before that. There is nothing to close.
 */
public class RecordStorage implements IStorage {

    /** The key of the size of a record in {@link StorageLayout#FILENAME}. */
    public static final String RECORD_SIZE = "recordSize";
    /** The key of the number of records in a data file in {@link StorageLayout#FILENAME}. */
    public static final String RECORDS_PER_FILE = "recordsPerFile";

    private static final String SUFFIX = ".rec";

    private static final int BUFFER_SIZE = 64 * 1024;

    private static final int READ_ATTEMPTS = 10;

    /**
     * What the storages of this package name after ids: a directory of digits, or a file with any extension.
     */
    private static final Pattern FILE_OF_A_STORAGE = Pattern.compile("-?\\d+(\\..*)?");

    /**
     * Whether the storage runs on Windows, which can't open a directory to force it; a field, so that the tests take
     * both ways on every system.
     */
    boolean windows = File.separatorChar == '\\';

    private String rootDirectory;
    private int recordSize = 32;
    private int recordsPerFile = 65536;
    private boolean syncOnSave = true;
    private boolean createRootDirectory = true;

    /**
     * A failed change puts the previous record back: under the lock of the id, or it would undo another change.
     */
    private final IdLocks locks = new IdLocks();
    private volatile boolean directorySyncFailed;
    private volatile Opened opened;

    /**
     * The storage as {@link #init()} opened it, which later changes of the settings don't touch.
     *
     * @param forcedFiles the numbers of the data files whose names this instance has forced to the disk
     */
    private record Opened(Path root, RecordFormat format, Set<Long> forcedFiles) {

        Path file(long id) {
            return root.resolve(format.fileNumber(id) + SUFFIX);
        }
    }

    /**
     * What to do with a record that is not empty.
     */
    private interface RecordAction {
        void accept(long id, byte[] record) throws StorageException;
    }

    /**
     * A storage with the defaults: set at least the {@link #setRootDirectory root directory}, then call
     * {@link #init()}.
     */
    public RecordStorage() {
    }

    /**
     * The directory that holds the files of the storage.
     *
     * @return the directory as it was set, or {@code null} if it was not, see {@link #setRootDirectory}
     */
    public String getRootDirectory() {
        return rootDirectory;
    }

    /**
     * The directory that holds the files of the storage, absolute or relative to the working directory; a directory
     * of its own. Required before {@link #init()}.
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
     * The size of a record.
     *
     * @return the size in bytes, see {@link #setRecordSize}
     */
    public int getRecordSize() {
        return recordSize;
    }

    /**
     * The size of a record, which holds a content shorter by five bytes: 32 by default, for 27 bytes. Part of the
     * format on disk.
     *
     * @param recordSize the size in bytes: 8, 16, 32, 64, 128 or 256
     * @throws IllegalArgumentException if it is any other number
     */
    public void setRecordSize(int recordSize) {
        if (recordSize < 8 || recordSize > 256 || Integer.bitCount(recordSize) != 1) {
            throw new IllegalArgumentException("The size of a record must be 8, 16, 32, 64, 128 or 256 bytes: "
                    + recordSize);
        }
        this.recordSize = recordSize;
    }

    /**
     * The number of records in a data file.
     *
     * @return the number of records, see {@link #setRecordsPerFile}
     */
    public int getRecordsPerFile() {
        return recordsPerFile;
    }

    /**
     * The number of consecutive ids whose records are in one data file; 65536 by default. Part of the format on disk.
     *
     * @param recordsPerFile the number of records, positive
     * @throws IllegalArgumentException if it is not positive
     */
    public void setRecordsPerFile(int recordsPerFile) {
        if (recordsPerFile <= 0) {
            throw new IllegalArgumentException("The number of records in a file must be positive: " + recordsPerFile);
        }
        this.recordsPerFile = recordsPerFile;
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
     * Whether a save or a delete returns only once it is on the disk. On by default; without it the changes of the
     * last seconds may be lost with the power.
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
     * Opens the storage in the root directory: creates the directory if it is missing and {@link
     * #setCreateRootDirectory allowed}, checks that its records are those this storage is set up for, and keeps their
     * format in a new root. An existing storage is not written.
     *
     * @throws StorageException if the root directory is not set, is missing and may not be created or can't be, holds
     *                          another storage or records of another format, or its format can't be read or kept
     */
    public void init() throws StorageException {
        if (rootDirectory == null) {
            throw new StorageException("The root directory is not set", null);
        }
        Path root = Paths.get(rootDirectory).toAbsolutePath();
        if (!Files.isDirectory(root)) {
            if (!createRootDirectory) {
                throw new StorageException("The root directory of the storage does not exist: " + root, null);
            }
            LOG.info("Creating a new storage in {}", root);
            try {
                Files.createDirectories(root);
            } catch (IOException e) {
                throw new StorageException("Can't create the root directory of the storage " + root, e, null);
            }
        }
        RecordFormat format = new RecordFormat(recordSize, recordsPerFile);
        try {
            checkFormat(root, format);
        } catch (IOException | DirectoryIteratorException e) {
            throw new StorageException("Can't read or keep the format of the storage in " + root, e, null);
        }
        opened = new Opened(root, format, ConcurrentHashMap.newKeySet());
    }

    private void checkFormat(Path root, RecordFormat format) throws IOException, StorageException {
        // Before the format is read: a process that opens the same new root keeps the format first, then saves.
        String file = fileOfAStorage(root);
        Properties kept = StorageLayout.load(root);
        if (kept == null) {
            if (file != null) {
                throw new StorageException("The directory " + root + " holds files of another storage, like " + file
                        + ", and no " + StorageLayout.FILENAME, null);
            }
            keepFormat(root, format);
            return;
        }
        String keptSize = kept.getProperty(RECORD_SIZE);
        String keptNumber = kept.getProperty(RECORDS_PER_FILE);
        if (keptSize == null || keptNumber == null) {
            throw new StorageException("The storage in " + root + " is not a RecordStorage: its "
                    + StorageLayout.FILENAME + " has no " + RECORD_SIZE + " or " + RECORDS_PER_FILE, null);
        }
        String keptFormat = "records of " + keptSize.trim() + " bytes, " + keptNumber.trim() + " in a file";
        if (!keptFormat.equals(format.toString())) {
            throw new StorageException("The storage in " + root + " keeps " + keptFormat + " (see "
                    + StorageLayout.FILENAME + "), but this RecordStorage is set up for " + format, null);
        }
    }

    /**
     * The name of a data file or of a directory of digits in the root, or {@code null} if it has none.
     */
    private static String fileOfAStorage(Path root) throws IOException {
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(root)) {
            for (Path entry : entries) {
                String name = entry.getFileName().toString();
                if (FILE_OF_A_STORAGE.matcher(name).matches()) {
                    return name;
                }
            }
        }
        return null;
    }

    /**
     * Also without {@link #setSyncOnSave sync on save}: the records can't be read if the format is lost.
     */
    private void keepFormat(Path root, RecordFormat format) throws IOException {
        Properties properties = new Properties();
        properties.setProperty(RECORD_SIZE, String.valueOf(format.recordSize()));
        properties.setProperty(RECORDS_PER_FILE, String.valueOf(format.recordsPerFile()));
        StorageLayout.store(root, properties);
        try (RandomAccessFile file = new RandomAccessFile(root.resolve(StorageLayout.FILENAME).toFile(), "rw")) {
            forceFile(file);
        }
        forceRoot(root);
    }

    private Opened opened() {
        Opened storage = opened;
        if (storage == null) {
            throw new IllegalStateException("RecordStorage.init() was not called");
        }
        return storage;
    }

    /**
     * Forces a file to the disk; a method of its own, so that the tests see it and make it fail.
     */
    void forceFile(RandomAccessFile file) throws IOException {
        file.getFD().sync();
    }

    /**
     * Opens a directory to force it; a method of its own, since Windows can't do it.
     */
    FileChannel openDirectory(Path directory) throws IOException {
        return FileChannel.open(directory, StandardOpenOption.READ);
    }

    /**
     * Forces the names of the files in the root. The change is on the disk by then, so a failure is only logged, once.
     */
    private void forceRoot(Path root) {
        if (windows || directorySyncFailed) {
            return;
        }
        try (FileChannel directory = openDirectory(root)) {
            directory.force(true);
        } catch (ClosedByInterruptException e) {
            // Not a failure of the disk: again, and the interrupt is left to the caller.
            Thread.interrupted();
            forceRoot(root);
            Thread.currentThread().interrupt();
        } catch (IOException | RuntimeException e) {
            directorySyncFailed = true;
            LOG.warn(e, "Can't write the directory of the storage {} to the disk; a file saved just before a power "
                    + "loss may be lost", root);
        }
    }

    /**
     * {@inheritDoc}
     * <p>
     * A content longer than a record holds is refused, see {@link #setRecordSize}.
     *
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws IllegalStateException if {@link #init()} was not called
     */
    @Override
    public SaveResult save(Long id, InputStream in) throws StorageException {
        try (StagedSave staged = stage(id, in)) {
            staged.commit();
            return staged.getResult();
        }
    }

    /**
     * {@inheritDoc}
     * <p>
     * A content longer than a record holds is refused, see {@link #setRecordSize}.
     *
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws IllegalStateException if {@link #init()} was not called
     */
    @Override
    public SaveResult write(Long id, ContentWriter writer) throws StorageException {
        Objects.requireNonNull(id, "id");
        FirstBytesOutputStream content = new FirstBytesOutputStream(opened().format().capacity() + 1);
        try {
            writer.writeTo(content);
        } catch (IOException e) {
            throw new StorageException("Can't save file for id '" + id + "'", e, id);
        }
        return save(id, new ByteArrayInputStream(content.toByteArray()));
    }

    /**
     * {@inheritDoc}
     * <p>
     * The content is kept in memory until {@link StagedSave#commit()} writes it; one longer than a record holds is
     * refused, see {@link #setRecordSize}.
     *
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws IllegalStateException if {@link #init()} was not called
     */
    @Override
    public StagedSave stage(Long id, InputStream in) throws StorageException {
        Opened storage;
        int capacity;
        byte[] content;
        try (in) {
            Objects.requireNonNull(id, "id");
            storage = opened();
            capacity = storage.format().capacity();
            content = in.readNBytes(capacity + 1);
        } catch (IOException e) {
            throw new StorageException("Can't save file for id '" + id + "'", e, id);
        }
        if (content.length > capacity) {
            throw new StorageException("The content for id '" + id + "' doesn't fit into a record: it is longer than "
                    + capacity + " bytes", id);
        }
        return new Staged(storage, id, content);
    }

    private final class Staged implements StagedSave {

        private final Opened storage;
        private final Long id;
        private final byte[] record;
        private final SaveResult result;
        private boolean committed;
        private boolean discarded;

        Staged(Opened storage, Long id, byte[] content) {
            this.storage = storage;
            this.id = id;
            this.record = storage.format().encode(content);
            this.result = new SaveResult(content.length, Sha256.hex(content));
        }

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
            try {
                replace(storage, id, record);
            } catch (IOException e) {
                throw new StorageException("Can't save file for id '" + id + "'", e, id);
            }
            committed = true;
        }

        @Override
        public void discard() {
            if (!committed) {
                discarded = true;
            }
        }
    }

    /**
     * Writes the record of an id over the previous one, and puts that back if it fails. Not through a FileChannel,
     * which an interrupt of the thread closes: the previous record could not be put back then.
     */
    private void replace(Opened storage, Long id, byte[] record) throws IOException {
        locks.<Void, IOException>withLock(id, () -> {
            long offset = storage.format().offset(id);
            try (RandomAccessFile file = new RandomAccessFile(storage.file(id).toFile(), "rw")) {
                byte[] previous = new byte[record.length]; // zeros past the end of the file, as in a hole
                file.seek(offset);
                file.read(previous);
                try {
                    writeRecord(file, offset, record);
                    if (syncOnSave) {
                        forceFile(file);
                    }
                } catch (IOException | RuntimeException e) {
                    try {
                        writeRecord(file, offset, previous);
                    } catch (IOException | RuntimeException restoring) {
                        e.addSuppressed(restoring);
                    }
                    throw e;
                }
            }
            return null;
        });
        Long number = storage.format().fileNumber(id);
        // After the root is forced, not before: another thread that saves to the same file must not return earlier.
        if (syncOnSave && !storage.forcedFiles().contains(number)) {
            forceRoot(storage.root());
            storage.forcedFiles().add(number);
        }
    }

    private static void writeRecord(RandomAccessFile file, long offset, byte[] record) throws IOException {
        file.seek(offset);
        file.write(record);
    }

    /**
     * The bytes at the place of a record: fewer than a record, or none, at the end of the data file.
     */
    private static byte[] readRecord(Opened storage, Long id) throws StorageException {
        try (FileChannel file = FileChannel.open(storage.file(id), StandardOpenOption.READ)) {
            return Channels.newInputStream(file.position(storage.format().offset(id)))
                    .readNBytes(storage.format().recordSize());
        } catch (NoSuchFileException e) {
            return new byte[0];
        } catch (IOException e) {
            throw new StorageException("Can't read file for id '" + id + "'", e, id);
        }
    }

    /**
     * The content of a file, or {@code null} if there is no such file.
     */
    private byte[] find(Long id) throws StorageException {
        Objects.requireNonNull(id, "id");
        Opened storage = opened();
        for (int attempt = 1; ; attempt++) {
            byte[] record = readRecord(storage, id);
            if (RecordFormat.isEmpty(record)) {
                return null;
            }
            byte[] content = storage.format().decode(record);
            if (content != null) {
                return content;
            }
            if (attempt == READ_ATTEMPTS) {
                throw new StorageFileDamagedException(id);
            }
            // Another thread or process may be writing it.
            pause();
        }
    }

    /**
     * Waits for a write of a record to end, which takes microseconds.
     */
    void pause() {
        LockSupport.parkNanos(1_000_000);
    }

    private byte[] get(Long id) throws StorageException {
        byte[] content = find(id);
        if (content == null) {
            throw new StorageFileNotFoundException(id);
        }
        return content;
    }

    @Override
    public void read(Long id, OutputStream out) throws StorageException {
        byte[] content = get(id);
        try {
            out.write(content);
        } catch (IOException e) {
            throw new StorageException("Can't read file for id '" + id + "'", e, id);
        }
    }

    @Override
    public InputStream readAsStream(Long id) throws StorageException {
        return new ByteArrayInputStream(get(id));
    }

    @Override
    public FileTail readTail(Long id, int maxBytes) throws StorageException {
        byte[] content = get(id);
        return new FileTail(content.length, Arrays.copyOfRange(content,
                content.length - Math.min(maxBytes, content.length), content.length));
    }

    @Override
    public long size(Long id) throws StorageException {
        byte[] content = find(id);
        return content == null ? 0L : content.length;
    }

    /**
     * {@inheritDoc}
     * <p>
     * A damaged file exists.
     */
    @Override
    public boolean isExists(Long id) throws StorageException {
        Objects.requireNonNull(id, "id");
        return !RecordFormat.isEmpty(readRecord(opened(), id));
    }

    @Override
    public void delete(Long id) throws StorageException {
        if (!isExists(id)) {
            return;
        }
        Opened storage = opened();
        try {
            replace(storage, id, new byte[storage.format().recordSize()]);
        } catch (IOException e) {
            throw new StorageException("Can't delete file for id '" + id + "'", e, id);
        }
    }

    /**
     * {@inheritDoc}
     * <p>
     * Reads all data files; a damaged file is visited too.
     */
    @Override
    public void forEachId(IdAction action) throws StorageException {
        forEachRecord((id, record) -> action.accept(id));
    }

    private void forEachRecord(RecordAction action) throws StorageException {
        Opened storage = opened();
        RecordFormat format = storage.format();
        try {
            for (long number : fileNumbers(storage.root())) {
                Path file = storage.root().resolve(number + SUFFIX);
                try (InputStream in = new BufferedInputStream(Files.newInputStream(file), BUFFER_SIZE)) {
                    long id = number * format.recordsPerFile();
                    for (byte[] record; (record = in.readNBytes(format.recordSize())).length > 0; id++) {
                        // A record past the end of the range of the file, or of all ids, has no id.
                        if (format.fileNumber(id) == number && !RecordFormat.isEmpty(record)) {
                            action.accept(id, record);
                        }
                    }
                }
            }
        } catch (IOException | DirectoryIteratorException e) {
            throw new StorageException("Can't list the files in " + storage.root(), e, null);
        }
    }

    /**
     * The numbers of the data files; a file whose name does not give its number back is not one.
     */
    private static List<Long> fileNumbers(Path root) throws IOException {
        List<Long> numbers = new ArrayList<>();
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(root, "*" + SUFFIX)) {
            for (Path entry : entries) {
                String name = entry.getFileName().toString();
                try {
                    long number = Long.parseLong(name.substring(0, name.length() - SUFFIX.length()));
                    if (name.equals(number + SUFFIX)) {
                        numbers.add(number);
                    }
                } catch (NumberFormatException e) {
                    // The file of someone else.
                }
            }
        }
        return numbers;
    }

    /**
     * Does nothing: the records are counted on every call of {@link #getStorageInfo()}.
     */
    @Override
    public void rebuild() throws StorageException {
        // Nothing is kept that could be wrong.
    }

    /**
     * {@inheritDoc}
     * <p>
     * Its methods read the records on every call. The storage keeps no history: every day since its creation has the
     * files there are now, with {@link DayInfo#exact()} false.
     *
     * @throws IllegalStateException if {@link #init()} was not called
     */
    @Override
    public IStorageInfo getStorageInfo() throws StorageException {
        return new Info(opened().root());
    }

    private final class Info implements IStorageInfo {

        private final Path root;

        Info(Path root) {
            this.root = root;
        }

        /**
         * All files as the opening balance of a history without days; a damaged file has no size.
         */
        private DayHistory count() throws StorageException {
            DayHistory history = new DayHistory(getCreated(), null, getZone());
            long[] counted = new long[2];
            RecordFormat format = opened().format();
            forEachRecord((id, record) -> {
                byte[] content = format.decode(record);
                counted[0]++;
                counted[1] += content == null ? 0 : content.length;
            });
            history.setOpening(counted[0], counted[1]);
            return history;
        }

        @Override
        public long getFileCount() throws StorageException {
            return count().openingFiles();
        }

        @Override
        public long getTotalSize() throws StorageException {
            return count().openingBytes();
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

        @Override
        public List<DayInfo> getDays(LocalDate from, LocalDate to) throws StorageException {
            return count().days(from, to, LocalDate.now(), new DayChanges());
        }
    }
}
