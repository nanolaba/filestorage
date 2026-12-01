package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.IStorageInfo;
import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileNotFoundException;
import com.nanolaba.filestorage.util.HashingOutputStream;
import com.nanolaba.filestorage.util.IdLocks;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

/**
 * Keeps every file as a file on disk.
 * <p>
 * The decimal id is cut into groups of {@link #getMaxSubdirNameLength()} digits: every group but the last is a
 * directory, the last one is the file name. With the defaults the file with id 1234567 is
 * {@code <root>/123/456/7.dt}. This layout is the storage format: storages written by earlier versions are read
 * as they are, and the root keeps it in {@link StorageLayout#FILENAME}, so a storage set up for another layout
 * refuses the directory.
 * <p>
 * A file is written to a temporary file next to it and then renamed over the old version, so a reader never sees a
 * half-written file and a failed save leaves the previous version in place. With {@link #setSyncOnSave sync on save}
 * (the default) the data reaches the disk before the rename and the new name after it, so a power loss can't leave an
 * empty file under the name either; on Windows the new name may then be lost, giving the previous version back.
 * <p>
 * Configure it with the setters and call {@link #init()} before use.
 */
public class FileStorage implements IStorage {

    private static final System.Logger LOG = System.getLogger(FileStorage.class.getName());

    private static final String TEMP_SUFFIX = ".tmp";

    private static final boolean WINDOWS = File.separatorChar == '\\';

    /**
     * The temporary files of {@link #save}, of {@link com.nanolaba.filestorage.util.PlainToGzipConverter} and of
     * {@link StorageLayout#write}.
     */
    private static final Pattern TEMPORARY_FILE = Pattern.compile("(-?\\d+\\..+|storage\\.properties\\.[0-9a-z]+)\\.tmp");

    /**
     * Unique names for temporary files, cheaper than {@link Files#createTempFile}. Starting from the clock keeps two
     * processes apart; when they meet anyway, the file is created with the next name.
     */
    private static final AtomicLong TEMP_NAMES = new AtomicLong(System.nanoTime());

    /**
     * Makes "read the old size, replace or delete the file, count the change" one step for an id, so concurrent saves
     * and deletes of the same file keep the statistics exact.
     */
    private final IdLocks locks = new IdLocks();

    private int maxSubdirNameLength = 3;
    private int bufferSize = 64 * 1024;
    private boolean syncOnSave = true;
    private boolean createRootDirectory = true;
    private boolean trackStatistics = true;
    private Duration temporaryFileMaxAge = Duration.ofDays(1);
    private volatile boolean directorySyncFailed;
    private volatile FileStorageInfo storageInfo;

    private String datafileExtension = "dt";

    private String rootDirectory;

    public int getMaxSubdirNameLength() {
        return maxSubdirNameLength;
    }

    /**
     * Part of the format on disk: see {@link StorageLayout}.
     */
    public void setMaxSubdirNameLength(int maxSubdirNameLength) {
        if (maxSubdirNameLength <= 0) {
            throw new IllegalArgumentException("The length of a directory name must be positive: "
                    + maxSubdirNameLength);
        }
        this.maxSubdirNameLength = maxSubdirNameLength;
    }

    public int getBufferSize() {
        return bufferSize;
    }

    public void setBufferSize(int bufferSize) {
        if (bufferSize <= 0) {
            throw new IllegalArgumentException("The buffer size must be positive: " + bufferSize);
        }
        this.bufferSize = bufferSize;
    }

    public String getRootDirectory() {
        return rootDirectory;
    }

    public String getDatafileExtension() {
        return datafileExtension;
    }

    /**
     * The extension without the dot, such as {@code dt} or {@code gz}. Part of the format on disk: see
     * {@link StorageLayout}.
     */
    public void setDatafileExtension(String datafileExtension) {
        if (datafileExtension == null || datafileExtension.isEmpty()) {
            throw new IllegalArgumentException("The data file extension is empty");
        }
        if (datafileExtension.startsWith(".")) {
            throw new IllegalArgumentException("The data file extension goes without the dot: " + datafileExtension);
        }
        // Windows drops a dot or a space at the end of a file name.
        if (datafileExtension.endsWith(".") || datafileExtension.endsWith(" ")
                || datafileExtension.indexOf('/') >= 0 || datafileExtension.indexOf('\\') >= 0) {
            throw new IllegalArgumentException("Not a file name extension: '" + datafileExtension + "'");
        }
        this.datafileExtension = datafileExtension;
    }

    public void setRootDirectory(String rootDirectory) {
        this.rootDirectory = rootDirectory;
    }

    public void setRootDirectoryFile(File rootDirectory) {
        this.rootDirectory = rootDirectory.getAbsolutePath();
    }

    /**
     * Opens the storage in the root directory: creates the directory if it is missing and {@link
     * #setCreateRootDirectory allowed}, and checks that its files are laid out as this storage is set up (see
     * {@link StorageLayout}).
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
            LOG.log(System.Logger.Level.INFO, "Creating a new storage in " + root);
        }
        FileStorageInfo info = createFileStorage();
        checkLayout(root);
        storageInfo = info;
    }

    private void checkLayout(Path root) throws StorageException {
        StorageLayout layout = new StorageLayout(datafileExtension, maxSubdirNameLength);
        try {
            StorageLayout kept = StorageLayout.read(root);
            if (kept != null) {
                if (!kept.equals(layout)) {
                    throw new StorageException("The storage in " + root + " keeps " + kept + " (see "
                            + StorageLayout.FILENAME + "), but this FileStorage is set up for " + layout, null);
                }
                return;
            }
            String difference = layout.differenceFromFiles(root);
            if (difference != null) {
                throw new StorageException("The storage in " + root + " has " + difference
                        + ", but this FileStorage is set up for " + layout, null);
            }
        } catch (IOException e) {
            throw new StorageException("Can't read the layout of the storage in " + root, e, null);
        }
        try {
            layout.write(root);
        } catch (IOException e) {
            // A storage this process only reads: it is checked against its files every time instead.
            LOG.log(System.Logger.Level.DEBUG, "Can't keep the layout of the storage in " + root, e);
        }
    }

    public boolean isCreateRootDirectory() {
        return createRootDirectory;
    }

    /**
     * Whether {@link #init()} creates a missing root directory. On by default; turn it off where the storage
     * already exists, so a misspelt path fails instead of starting an empty storage.
     */
    public void setCreateRootDirectory(boolean createRootDirectory) {
        this.createRootDirectory = createRootDirectory;
    }

    protected FileStorageInfo createFileStorage() throws StorageException {
        return new FileStorageInfo(rootDirectory);
    }

    private FileStorageInfo info() {
        FileStorageInfo info = storageInfo;
        if (info == null) {
            throw new IllegalStateException("FileStorage.init() was not called");
        }
        return info;
    }

    /**
     * Counts the data files anew and deletes the temporary files of saves cut off by a killed process, those not
     * written for {@link #setTemporaryFileMaxAge the maximum age}. Run it when nothing else changes the storage: a
     * file saved or deleted while the tree is walked may be counted wrong.
     */
    @Override
    public void rebuild() throws StorageException {
        FileStorageInfo info = info();
        String suffix = '.' + datafileExtension;
        FileTime staleBefore = FileTime.from(Instant.now().minus(temporaryFileMaxAge));
        long[] countAndSize = new long[2];
        try {
            Files.walkFileTree(Paths.get(rootDirectory), new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attributes) {
                    String name = file.getFileName().toString();
                    if (attributes.isRegularFile() && TEMPORARY_FILE.matcher(name).matches()
                            && attributes.lastModifiedTime().compareTo(staleBefore) < 0) {
                        deleteQuietly(file);
                    } else if (attributes.isRegularFile() && name.endsWith(suffix)) {
                        countAndSize[0]++;
                        countAndSize[1] += attributes.size();
                    }
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult visitFileFailed(Path file, IOException e) throws IOException {
                    // A file deleted while the tree is walked.
                    if (e instanceof NoSuchFileException) {
                        return FileVisitResult.CONTINUE;
                    }
                    throw e;
                }
            });
        } catch (IOException e) {
            throw new StorageException("Can't count the files in " + rootDirectory, e, null);
        }
        info.reset(countAndSize[0], countAndSize[1]);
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
        try (Staged staged = stageWith(id, writer)) {
            staged.commit();
            return staged.getResult();
        } catch (IOException e) {
            throw new StorageException("Can't save file for id '" + id + "'", e, id);
        }
    }

    /**
     * Writes the file next to its target under a temporary name, which {@link StagedSave#commit()} renames over the
     * target. A temporary file left by a process that died is deleted by {@link #rebuild()}.
     */
    @Override
    public StagedSave stage(Long id, InputStream in) throws StorageException {
        boolean inputClosed = false;
        try {
            Objects.requireNonNull(id, "id");
            Staged staged = stageWith(id, out -> copy(in, out));
            // Before the file is staged: a failure to close the input still leaves the previous version.
            inputClosed = true;
            try {
                in.close();
            } catch (IOException e) {
                staged.discard();
                throw e;
            }
            return staged;
        } catch (IOException e) {
            throw new StorageException("Can't save file for id '" + id + "'", e, id);
        } finally {
            if (!inputClosed) {
                closeQuietly(in);
            }
        }
    }

    private Staged stageWith(Long id, ContentWriter writer) throws IOException {
        FileStorageInfo info = info();
        Path file = path(id);
        Path temp = null;
        try {
            FileChannel opened = null;
            boolean directoriesCreated = false;
            while (opened == null) {
                temp = file.resolveSibling(file.getFileName() + "." + Long.toString(TEMP_NAMES.incrementAndGet(), 36)
                        + TEMP_SUFFIX);
                try {
                    opened = FileChannel.open(temp, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
                } catch (NoSuchFileException e) {
                    // The first file in this directory: creating the directories every time costs a system call.
                    Files.createDirectories(file.getParent());
                    directoriesCreated = true;
                } catch (FileAlreadyExistsException e) {
                    // Another process has taken the name.
                }
            }
            HashingOutputStream out;
            try (FileChannel channel = opened) {
                out = new HashingOutputStream(Channels.newOutputStream(channel));
                writer.writeTo(out);
                if (syncOnSave) {
                    forceFile(channel);
                }
            }
            Staged staged = new Staged(id, info, file, temp, directoriesCreated, out.result());
            temp = null;
            return staged;
        } finally {
            if (temp != null) {
                deleteQuietly(temp);
            }
        }
    }

    /**
     * Walks the tree: the ids come from the names of the data files, and a file whose name does not give back its
     * own path, such as one of another layout, is skipped.
     */
    @Override
    public void forEachId(IdAction action) throws StorageException {
        Path root = Paths.get(rootDirectory).toAbsolutePath();
        String suffix = '.' + datafileExtension;
        try {
            Files.walkFileTree(root, new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attributes) {
                    Long id = attributes.isRegularFile() ? idOf(root, file, suffix) : null;
                    if (id != null) {
                        try {
                            action.accept(id);
                        } catch (StorageException e) {
                            throw new ActionFailure(e);
                        }
                    }
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult visitFileFailed(Path file, IOException e) throws IOException {
                    // A file deleted while the tree is walked.
                    if (e instanceof NoSuchFileException) {
                        return FileVisitResult.CONTINUE;
                    }
                    throw e;
                }
            });
        } catch (ActionFailure e) {
            throw e.failure;
        } catch (IOException e) {
            throw new StorageException("Can't list the files in " + root, e, null);
        }
    }

    /**
     * The id of a data file, or {@code null} for any other file.
     */
    private Long idOf(Path root, Path file, String suffix) {
        String name = file.getFileName().toString();
        if (!name.endsWith(suffix)) {
            return null;
        }
        Path relative = root.relativize(file);
        StringBuilder digits = new StringBuilder();
        for (int i = 0; i < relative.getNameCount() - 1; i++) {
            digits.append(relative.getName(i));
        }
        digits.append(name, 0, name.length() - suffix.length());
        Long id;
        try {
            id = Long.valueOf(digits.toString());
        } catch (NumberFormatException e) {
            return null;
        }
        return path(id).equals(file) ? id : null;
    }

    private static final class ActionFailure extends RuntimeException {

        final StorageException failure;

        ActionFailure(StorageException failure) {
            super(failure);
            this.failure = failure;
        }
    }

    /**
     * A file written under a temporary name next to its target.
     */
    private final class Staged implements StagedSave {

        private final Long id;
        private final FileStorageInfo info;
        private final Path file;
        private final Path temp;
        private final boolean directoriesCreated;
        private final SaveResult result;
        private boolean committed;
        private boolean discarded;

        Staged(Long id, FileStorageInfo info, Path file, Path temp, boolean directoriesCreated, SaveResult result) {
            this.id = id;
            this.info = info;
            this.file = file;
            this.temp = temp;
            this.directoriesCreated = directoriesCreated;
            this.result = result;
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
            long length = result.getBytesSaved();
            try {
                if (trackStatistics) {
                    locks.withLock(id, () -> {
                        long previousLength = sizeOrMinusOne(file);
                        AtomicMove.replace(temp, file);
                        if (previousLength < 0) {
                            updateStatistics(info, 1L, length);
                        } else {
                            updateStatistics(info, 0L, length - previousLength);
                        }
                        return null;
                    });
                } else {
                    AtomicMove.replace(temp, file);
                }
            } catch (IOException e) {
                throw new StorageException("Can't save file for id '" + id + "'", e, id);
            }
            committed = true;
            if (syncOnSave) {
                forceDirectories(file.getParent(), directoriesCreated);
            }
        }

        @Override
        public void discard() {
            if (!committed && !discarded) {
                discarded = true;
                deleteQuietly(temp);
            }
        }
    }

    /**
     * The file is saved or deleted by now, so a failure to write the statistics must not fail the operation: the
     * counts are right in memory and are written with the next change.
     */
    private void updateStatistics(FileStorageInfo info, long fileCountDelta, long totalSizeDelta) {
        try {
            info.update(fileCountDelta, totalSizeDelta);
        } catch (StorageException | RuntimeException e) {
            LOG.log(System.Logger.Level.WARNING, "Can't save the statistics of the storage " + rootDirectory, e);
        }
    }

    private long copy(InputStream in, OutputStream out) throws IOException {
        byte[] buffer = new byte[bufferSize];
        long total = 0;
        for (int n; (n = in.read(buffer)) != -1; ) {
            out.write(buffer, 0, n);
            total += n;
        }
        return total;
    }

    private static long sizeOrMinusOne(Path file) throws IOException {
        try {
            return Files.size(file);
        } catch (NoSuchFileException e) {
            return -1L;
        }
    }

    private static void closeQuietly(InputStream in) {
        try {
            in.close();
        } catch (IOException | RuntimeException ignored) {
            // The save fails anyway, with its own cause.
        }
    }

    private static void deleteQuietly(Path file) {
        try {
            Files.deleteIfExists(file);
        } catch (IOException ignored) {
            // A temporary file nobody reads: rebuild() and the readers skip it.
        }
    }

    @Override
    public void read(Long id, OutputStream out) throws StorageException {
        try (InputStream in = readAsStream(id)) {
            copy(in, out);
        } catch (IOException e) {
            throw new StorageException("Can't read file for id '" + id + '\'', e, id);
        }
    }

    @Override
    public InputStream readAsStream(Long id) throws StorageException {
        Objects.requireNonNull(id, "id");
        try {
            return Files.newInputStream(path(id));
        } catch (NoSuchFileException e) {
            throw new StorageFileNotFoundException(id);
        } catch (IOException e) {
            throw new StorageException("Can't read file for id '" + id + '\'', e, id);
        }
    }

    @Override
    public void delete(Long id) throws StorageException {
        Objects.requireNonNull(id, "id");
        FileStorageInfo info = info();
        Path file = path(id);
        try {
            if (!trackStatistics) {
                Files.deleteIfExists(file);
                return;
            }
            locks.withLock(id, () -> {
                long length = sizeOrMinusOne(file);
                if (length >= 0 && Files.deleteIfExists(file)) {
                    updateStatistics(info, -1L, -length);
                }
                return null;
            });
        } catch (IOException e) {
            throw new StorageException("Can't delete file for id '" + id + '\'', e, id);
        }
    }

    @Override
    public long size(Long id) throws StorageException {
        Objects.requireNonNull(id, "id");
        try {
            return Math.max(0L, sizeOrMinusOne(path(id)));
        } catch (IOException e) {
            throw new StorageException("Can't read the size of file for id '" + id + '\'', e, id);
        }
    }

    @Override
    public boolean isExists(Long id) throws StorageException {
        Objects.requireNonNull(id, "id");
        return Files.exists(path(id));
    }

    @Override
    public IStorageInfo getStorageInfo() throws StorageException {
        return info();
    }

    private Path path(Long id) {
        return getFileForId(rootDirectory, id).toPath();
    }

    public boolean isTrackStatistics() {
        return trackStatistics;
    }

    /**
     * Whether every save and delete counts the change and writes the counts to {@code info.properties}. On by
     * default. Off, a save writes only the file and takes no lock, and {@link #getStorageInfo()} gives the counts
     * of the last {@link #rebuild()}. The counts are statistics in any case: two processes writing to one storage
     * overwrite each other's, and a killed process loses its last changes.
     */
    public void setTrackStatistics(boolean trackStatistics) {
        this.trackStatistics = trackStatistics;
    }

    public Duration getTemporaryFileMaxAge() {
        return temporaryFileMaxAge;
    }

    /**
     * How long a temporary file goes unwritten before {@link #rebuild()} takes it for the remains of a cut off save
     * and deletes it. A day by default: a save writes its file all the time, however slow its input.
     */
    public void setTemporaryFileMaxAge(Duration temporaryFileMaxAge) {
        if (temporaryFileMaxAge == null || temporaryFileMaxAge.isNegative()) {
            throw new IllegalArgumentException("Not an age: " + temporaryFileMaxAge);
        }
        this.temporaryFileMaxAge = temporaryFileMaxAge;
    }

    public boolean isSyncOnSave() {
        return syncOnSave;
    }

    /**
     * Whether {@link #save} returns only after the file is on the disk, so a power loss right after it can't leave
     * an empty or a half-written file. On by default; it costs a few milliseconds a save, more on slow disks.
     */
    public void setSyncOnSave(boolean syncOnSave) {
        this.syncOnSave = syncOnSave;
    }

    /**
     * Writes the data of a saved file to the disk before it replaces the previous version.
     */
    protected void forceFile(FileChannel channel) throws IOException {
        channel.force(true);
    }

    /**
     * Writes the entries of a directory to the disk, so a file renamed into it keeps its name after a power loss.
     * Does nothing on Windows, where a directory can't be opened as a file.
     */
    protected void forceDirectory(Path directory) throws IOException {
        if (WINDOWS) {
            return;
        }
        try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
            channel.force(true);
        }
    }

    /**
     * The directory of a saved file and, if the save created directories, every directory up to the root, since each
     * holds the entry of a new one. The file is saved by then, so a failure is logged, not thrown; a file system that
     * can't force a directory is logged once.
     */
    private void forceDirectories(Path directory, boolean created) {
        if (directorySyncFailed) {
            return;
        }
        Path root = Paths.get(rootDirectory).toAbsolutePath();
        try {
            forceDirectory(directory);
            if (created) {
                for (Path parent = directory.getParent(); parent != null && parent.startsWith(root);
                     parent = parent.getParent()) {
                    forceDirectory(parent);
                }
            }
        } catch (IOException | RuntimeException e) {
            directorySyncFailed = true;
            LOG.log(System.Logger.Level.WARNING, "Can't write the directories of the storage " + rootDirectory
                    + " to the disk; a file saved just before a power loss may be lost", e);
        }
    }

    public File getFileForId(String rootDirectory, Long id) {
        String serializedId = serializeId(id);
        StringBuilder path = new StringBuilder(rootDirectory.length() + serializedId.length() * 2 + 8)
                .append(rootDirectory);

        for (int i = 0; i < serializedId.length(); i++) {
            if (i % maxSubdirNameLength == 0) {
                path.append('/');
            }
            path.append(serializedId.charAt(i));
        }

        path.append('.').append(datafileExtension);

        return new File(path.toString()).getAbsoluteFile();
    }

    public String serializeId(Long id) {
        return String.valueOf(id);
    }
}
