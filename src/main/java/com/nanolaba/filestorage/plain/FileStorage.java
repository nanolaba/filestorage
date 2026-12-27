package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.FileTail;
import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.IStorageInfo;
import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileNotFoundException;
import com.nanolaba.filestorage.util.DayChanges;
import com.nanolaba.filestorage.util.HashingOutputStream;
import com.nanolaba.filestorage.util.IdLocks;
import com.nanolaba.logging.LOG;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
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
 * Configure it with the setters and call {@link #init()} before use; {@link #close()} an instance that
 * {@link #setTrackStatistics tracks statistics}. Before {@code init()} the methods that save or delete a file,
 * {@link #rebuild()} and {@link #getStorageInfo()} throw {@link IllegalStateException}.
 */
public class FileStorage implements IStorage, AutoCloseable {

    private static final String TEMP_SUFFIX = ".tmp";

    private static final boolean WINDOWS = File.separatorChar == '\\';

    /**
     * How many times, 10 ms apart, a file is looked for that Windows refuses: a replace by another process takes a few
     * milliseconds, and a file that stays refused must not hold the reader up for long.
     */
    private static final int LOOKS = 20;

    /**
     * Whether the storage runs on Windows, where {@link #forceDirectory} does nothing and {@link #look} looks twice; a
     * field, so that the tests take both ways on every system.
     */
    boolean windows = WINDOWS;

    /**
     * The temporary files of {@link #save}, of {@link com.nanolaba.filestorage.util.PlainToGzipConverter}, of
     * {@link StorageLayout#write} and of {@code info.properties}.
     */
    private static final Pattern TEMPORARY_FILE =
            Pattern.compile("(-?\\d+\\..+|(storage|info)\\.properties\\.[0-9a-z]+)\\.tmp");

    /**
     * The directories of the layout: groups of digits, the first one with the minus of a negative id, which is a
     * directory of its own when the groups are one digit long. Other directories, such as {@code statistics/} or
     * another storage nested in the root, are not walked.
     */
    private static final Pattern LAYOUT_DIRECTORY = Pattern.compile("-?\\d*");

    /**
     * One walk of the tree at a time for a root, whichever instance runs it.
     */
    private static final ConcurrentMap<Path, ReentrantLock> WALKS = new ConcurrentHashMap<>();

    /**
     * Unique names for temporary files, cheaper than {@link Files#createTempFile}. Starting from the clock keeps two
     * processes apart; when they meet anyway, the file is created with the next name.
     */
    private static final AtomicLong TEMP_NAMES = new AtomicLong(System.nanoTime());

    /**
     * Makes "read the old version, replace or delete the file, count the change" one step for an id, so concurrent
     * saves and deletes of the same file keep the statistics exact. Without statistics only the rename itself runs
     * under the lock, for {@link #look}.
     */
    final IdLocks locks = new IdLocks();

    private int maxSubdirNameLength = 3;
    private int bufferSize = 64 * 1024;
    private boolean syncOnSave = true;
    private boolean createRootDirectory = true;
    private boolean trackStatistics;
    private Clock clock = Clock.systemUTC();

    /**
     * The clock that dates the files; a test gives one that stands still.
     */
    Supplier<Instant> systemClock = Instant::now;
    private ZoneId statisticsZone = ZoneId.systemDefault();
    private Duration statisticsFlushInterval = Duration.ofSeconds(5);
    private LocalTime rebuildTime = LocalTime.of(3, 0);
    private Duration rebuildDelayAfterInit = Duration.ofMinutes(1);
    private Duration temporaryFileMaxAge = Duration.ofDays(1);
    private volatile boolean directorySyncFailed;
    private volatile boolean countFailing;
    private volatile FileStorageInfo storageInfo;

    private String datafileExtension = "dt";

    private String rootDirectory;

    /**
     * A storage with the defaults: set at least the {@link #setRootDirectory root directory}, then call
     * {@link #init()}.
     */
    public FileStorage() {
    }

    /**
     * The number of characters of the decimal id in a directory name.
     *
     * @return the number of characters, see {@link #setMaxSubdirNameLength}
     */
    public int getMaxSubdirNameLength() {
        return maxSubdirNameLength;
    }

    /**
     * The number of characters of the decimal id in a directory name, and at most in the file name; 3 by default.
     * Part of the format on disk: see {@link StorageLayout}.
     *
     * @param maxSubdirNameLength the number of characters, positive
     * @throws IllegalArgumentException if it is not positive
     */
    public void setMaxSubdirNameLength(int maxSubdirNameLength) {
        if (maxSubdirNameLength <= 0) {
            throw new IllegalArgumentException("The length of a directory name must be positive: "
                    + maxSubdirNameLength);
        }
        this.maxSubdirNameLength = maxSubdirNameLength;
    }

    /**
     * The size of the buffer that copies a stream into a file or out of it.
     *
     * @return the size in bytes, see {@link #setBufferSize}
     */
    public int getBufferSize() {
        return bufferSize;
    }

    /**
     * The size of the buffer that copies a stream into a file or out of it; 64 KB by default.
     *
     * @param bufferSize the size in bytes, positive
     * @throws IllegalArgumentException if it is not positive
     */
    public void setBufferSize(int bufferSize) {
        if (bufferSize <= 0) {
            throw new IllegalArgumentException("The buffer size must be positive: " + bufferSize);
        }
        this.bufferSize = bufferSize;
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
     * The extension of the data files.
     *
     * @return the extension without the dot, see {@link #setDatafileExtension}
     */
    public String getDatafileExtension() {
        return datafileExtension;
    }

    /**
     * The extension without the dot, such as {@code dt} or {@code gz}. Part of the format on disk: see
     * {@link StorageLayout}. {@code dt} by default.
     *
     * @param datafileExtension the extension without the dot
     * @throws IllegalArgumentException if it is {@code null} or empty, begins with a dot, ends with a dot or a space,
     *                                  or holds a slash or a backslash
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

    /**
     * The directory that holds the files of the storage, absolute or relative to the working directory. Required
     * before {@link #init()}.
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
     * Opens the storage in the root directory: creates the directory if it is missing and {@link
     * #setCreateRootDirectory allowed}, checks that its files are laid out as this storage is set up (see
     * {@link StorageLayout}) and, if it {@link #setTrackStatistics tracks statistics}, starts counting.
     *
     * @throws StorageException if the root directory is not set, is missing and may not be created or can't be,
     *                          holds a storage laid out otherwise, or its layout can't be read
     */
    public void init() throws StorageException {
        if (rootDirectory == null) {
            throw new StorageException("The root directory is not set", null);
        }
        Path root = root();
        if (!Files.isDirectory(root)) {
            if (readOnly() || !createRootDirectory) {
                throw new StorageException("The root directory of the storage does not exist: " + root, null);
            }
            LOG.info("Creating a new storage in {}", root);
            try {
                Files.createDirectories(root);
            } catch (IOException e) {
                throw new StorageException("Can't create the root directory of the storage " + root, e, null);
            }
        }
        checkLayout(root);
        FileStorageInfo info = new FileStorageInfo(root.normalize(), clock, statisticsZone);
        if (trackStatistics && !readOnly()) {
            info.startTracking(statisticsFlushInterval, rebuildTime, rebuildDelayAfterInit, this::rebuildUnlessWalking);
        }
        FileStorageInfo previous = storageInfo;
        storageInfo = info;
        if (previous != null) {
            previous.close();
        }
    }

    /**
     * Whether the storage only reads its root: then it writes nothing there, not even on {@link #init()}.
     */
    boolean readOnly() {
        return false;
    }

    private Path root() {
        return Paths.get(rootDirectory).toAbsolutePath();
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
        if (readOnly()) {
            return;
        }
        try {
            writeLayout(layout, root);
        } catch (IOException e) {
            // A storage this process only reads: it is checked against its files every time instead.
            LOG.debug(e, "Can't keep the layout of the storage in {}", root);
        }
    }

    /**
     * Keeps the layout in the root; a method of its own, so that the tests make it fail.
     */
    void writeLayout(StorageLayout layout, Path root) throws IOException {
        layout.write(root);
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

    private FileStorageInfo info() {
        FileStorageInfo info = storageInfo;
        if (info == null) {
            throw new IllegalStateException("FileStorage.init() was not called");
        }
        return info;
    }

    /**
     * Walks the tree once: counts every data file on the day of its modification time in the
     * {@link #setStatisticsZone zone of the statistics}, so the days before the statistics were kept are restored from
     * the files. A time in the future counts today; one before 1990, as tools that lose dates leave (1970, or 1601 on
     * Windows), is taken for no date: such a file counts on the day the storage was created and doesn't move that day
     * back. It also deletes the temporary files of saves cut off by a killed process, those not written for
     * {@link #setTemporaryFileMaxAge the maximum age} by the time of the file system; and writes the statistics, where
     * the counts of the stored files are replaced with what it found and the deletions, which it can't see, stay. The
     * days after today, which a clock that ran ahead left, are dropped.
     * Also without {@link #setTrackStatistics tracking}, as an explicit request; with it the storage also walks by
     * itself, see {@link #setRebuildTime}.
     * <p>
     * It runs while the storage is in use: a file saved during the walk is left to the counters of the instance that
     * saved it. What it can count wrong is limited to the changes during the walk, deletes of files it has not
     * reached yet and changes by other instances, and the next walk corrects it. One walk of a root runs at a time in
     * this process, whichever instance runs it.
     *
     * @throws StorageException if the tree can't be walked or the statistics can't be written; then nothing is counted
     * @throws IllegalStateException if {@link #init()} was not called
     */
    @Override
    public void rebuild() throws StorageException {
        FileStorageInfo info = info();
        Path root = root();
        ReentrantLock walking = walkLock(root);
        walking.lock();
        try {
            walk(info, root, () -> false);
        } finally {
            walking.unlock();
        }
    }

    /**
     * The walk the statistics run by themselves: for the statistics {@code info}, which {@link #init()} may not have
     * published yet; skipped if another walk of the root is running in this process, and stopped at the next file
     * once {@code info} is closed.
     */
    boolean rebuildUnlessWalking(FileStorageInfo info) throws StorageException {
        Path root = root();
        ReentrantLock walking = walkLock(root);
        if (!walking.tryLock()) {
            return false;
        }
        try {
            walk(info, root, info::isClosed);
        } finally {
            walking.unlock();
        }
        return true;
    }

    static ReentrantLock walkLock(Path root) {
        return WALKS.computeIfAbsent(root.normalize(), key -> new ReentrantLock());
    }

    /**
     * Walks the tree and writes what it found; once {@code stop} says so, it ends at the next file or directory
     * without writing anything.
     */
    private void walk(FileStorageInfo info, Path root, BooleanSupplier stop) throws StorageException {
        String suffix = '.' + datafileExtension;
        LocalDate creationDay = LocalDate.ofInstant(info.getCreated(), statisticsZone); // as known before the walk
        awaitNextInstant();
        Instant walkStart = info.beginRebuild();
        // The time of the file system, which dates the temporary files, not the clock of the statistics: one set
        // ahead would take the files of saves under way for abandoned ones.
        Instant staleBefore = Instant.now().minus(temporaryFileMaxAge);
        DayChanges measured = new DayChanges();
        Instant[] earliest = new Instant[1];
        boolean finished = false;
        try {
            Files.walkFileTree(root, new LayoutVisitor(root) {
                @Override
                public FileVisitResult preVisitDirectory(Path directory, BasicFileAttributes attributes) {
                    return stop.getAsBoolean() ? FileVisitResult.TERMINATE
                            : super.preVisitDirectory(directory, attributes);
                }

                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attributes) {
                    if (stop.getAsBoolean()) {
                        return FileVisitResult.TERMINATE;
                    }
                    String name = file.getFileName().toString();
                    if (attributes.isRegularFile() && TEMPORARY_FILE.matcher(name).matches()
                            && attributes.lastModifiedTime().toInstant().isBefore(staleBefore)) {
                        deleteQuietly(file);
                    } else if (attributes.isRegularFile() && name.endsWith(suffix)) {
                        Instant modified = attributes.lastModifiedTime().toInstant();
                        Instant now = clock.instant();
                        if (!modified.isBefore(walkStart) && !modified.isAfter(now)) {
                            return FileVisitResult.CONTINUE; // saved during the walk: the counters have it
                        }
                        // The rule that dates a removed version too, with the creation day as known before the walk.
                        measured.saved(FileStorageInfo.versionDay(modified, now, statisticsZone, creationDay),
                                attributes.size());
                        Instant counted = FileStorageInfo.countedAt(modified, now);
                        if (counted != null && (earliest[0] == null || counted.isBefore(earliest[0]))) {
                            earliest[0] = counted; // an undated file doesn't move the creation back
                        }
                    }
                    return FileVisitResult.CONTINUE;
                }
            });
            if (stop.getAsBoolean()) {
                LOG.debug("The walk of the storage in {} has stopped: its statistics are closed", rootDirectory);
                return;
            }
            info.finishRebuild(walkStart, measured, earliest[0]);
            finished = true;
        } catch (IOException e) {
            throw new StorageException("Can't count the files in " + rootDirectory, e, null);
        } finally {
            if (!finished) {
                info.abortRebuild();
            }
        }
    }

    /**
     * Waits until the clock moves on. That of Windows does so in steps of up to 16 ms, so a file saved right before the
     * walk could have the time of its start and pass for one saved during it, which the walk leaves to the counters.
     */
    private void awaitNextInstant() {
        Instant called = systemClock.get();
        Instant now;
        do {
            now = systemClock.get();
        } while (now.equals(called));
    }

    /**
     * Walks the directories of the layout and skips a file deleted while the tree is walked.
     */
    static class LayoutVisitor extends SimpleFileVisitor<Path> {

        private final Path root;

        LayoutVisitor(Path root) {
            this.root = root;
        }

        @Override
        public FileVisitResult preVisitDirectory(Path directory, BasicFileAttributes attributes) {
            return directory.equals(root) || LAYOUT_DIRECTORY.matcher(directory.getFileName().toString()).matches()
                    ? FileVisitResult.CONTINUE : FileVisitResult.SKIP_SUBTREE;
        }

        @Override
        public FileVisitResult visitFileFailed(Path file, IOException e) throws IOException {
            if (e instanceof NoSuchFileException) {
                return FileVisitResult.CONTINUE;
            }
            throw e;
        }
    }

    /**
     * {@inheritDoc}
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
     *
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws IllegalStateException if {@link #init()} was not called
     */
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
     * {@inheritDoc}
     * <p>
     * Writes the file next to its target under a temporary name, which {@link StagedSave#commit()} renames over the
     * target. A temporary file left by a process that died is deleted by {@link #rebuild()}.
     *
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws IllegalStateException if {@link #init()} was not called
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
     * {@inheritDoc}
     * <p>
     * Walks the directories of the layout: the ids come from the names of the data files, and a file whose name does
     * not give back its own path, such as one of another layout, is skipped.
     */
    @Override
    public void forEachId(IdAction action) throws StorageException {
        Path root = root();
        String suffix = '.' + datafileExtension;
        try {
            Files.walkFileTree(root, new LayoutVisitor(root) {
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
                if (info.tracking()) {
                    locks.withLock(id, () -> {
                        BasicFileAttributes previous = attributesOrNull(file);
                        AtomicMove.replace(temp, file);
                        count(id, () -> info.saved(length, previous));
                        return null;
                    });
                } else {
                    // Locked for each attempt, not for the pauses: a file that a reader holds open keeps nobody waiting.
                    AtomicMove.replace(temp, file, (source, target) -> locks.withLock(id, () -> {
                        AtomicMove.ATOMIC.rename(source, target);
                        return null;
                    }));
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

    private void copy(InputStream in, OutputStream out) throws IOException {
        byte[] buffer = new byte[bufferSize];
        for (int n; (n = in.read(buffer)) != -1; ) {
            out.write(buffer, 0, n);
        }
    }

    /**
     * Counts the change of a file in the statistics. The file is replaced or deleted by then, so a failure is logged,
     * once for a series of failures, and never thrown; the next walk corrects the totals.
     */
    void count(Long id, Runnable change) {
        try {
            change.run();
            if (countFailing) {
                countFailing = false;
            }
        } catch (RuntimeException e) {
            if (!countFailing) {
                countFailing = true;
                LOG.warn(e, "Can't count the change of file for id '{}' in the statistics of the storage {}; the file is "
                        + "changed, and the next walk corrects the totals", id, rootDirectory);
            } else {
                LOG.debug(e, "Still can't count the changes in the statistics of the storage {}", rootDirectory);
            }
        }
    }

    /**
     * The size and the date of a file in one system call, or {@code null} if there is no such file.
     */
    private static BasicFileAttributes attributesOrNull(Path file) throws IOException {
        try {
            return Files.readAttributes(file, BasicFileAttributes.class);
        } catch (NoSuchFileException e) {
            return null;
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
            return look(id, Files::newInputStream);
        } catch (NoSuchFileException e) {
            throw new StorageFileNotFoundException(id);
        } catch (IOException e) {
            throw new StorageException("Can't read file for id '" + id + '\'', e, id);
        }
    }

    @Override
    public FileTail readTail(Long id, int maxBytes) throws StorageException {
        Objects.requireNonNull(id, "id");
        // One open file, so the size and the bytes are of the same version even if a save replaces the file meanwhile.
        try (SeekableByteChannel file = look(id, Files::newByteChannel)) {
            long size = file.size();
            int length = (int) Math.min(maxBytes, size);
            file.position(size - length);
            return new FileTail(size, Channels.newInputStream(file).readNBytes(length));
        } catch (NoSuchFileException e) {
            throw new StorageFileNotFoundException(id);
        } catch (IOException e) {
            throw new StorageException("Can't read the end of file for id '" + id + '\'', e, id);
        }
    }

    /**
     * {@inheritDoc}
     *
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws IllegalStateException if {@link #init()} was not called
     */
    @Override
    public void delete(Long id) throws StorageException {
        Objects.requireNonNull(id, "id");
        FileStorageInfo info = info();
        Path file = path(id);
        try {
            if (!info.tracking()) {
                Files.deleteIfExists(file);
                return;
            }
            locks.withLock(id, () -> {
                BasicFileAttributes previous = attributesOrNull(file);
                if (previous != null && Files.deleteIfExists(file)) {
                    count(id, () -> info.deleted(previous));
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
            return look(id, Files::size);
        } catch (NoSuchFileException e) {
            return 0L;
        } catch (IOException e) {
            throw new StorageException("Can't read the size of file for id '" + id + '\'', e, id);
        }
    }

    @Override
    public boolean isExists(Long id) throws StorageException {
        Objects.requireNonNull(id, "id");
        try {
            look(id, Files::size);
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    /**
     * What is asked of a file by its path.
     */
    interface Look<T> {
        T at(Path file) throws IOException;
    }

    /**
     * Opens the file or asks something about it. On Windows a rename over a file is not atomic for others: for a few
     * milliseconds its name is refused or not found at all. So there a look that fails in this way is repeated under
     * the lock of the id, where no save of this storage is renaming, and what another process causes to be refused is
     * tried for a while.
     */
    <T> T look(Long id, Look<T> look) throws IOException {
        Path file = path(id);
        try {
            return look.at(file);
        } catch (NoSuchFileException | AccessDeniedException e) {
            if (!windows) {
                throw e;
            }
            return RefusedAccess.retry(LOOKS, 10, () -> locks.withLock(id, () -> look.at(file)));
        }
    }

    /**
     * {@inheritDoc}
     * <p>
     * A {@link FileStorageInfo}: without {@link #setTrackStatistics tracking} its methods read what is on the disk.
     *
     * @throws IllegalStateException if {@link #init()} was not called
     */
    @Override
    public IStorageInfo getStorageInfo() throws StorageException {
        return info();
    }

    private Path path(Long id) {
        return getFileForId(rootDirectory, id).toPath();
    }

    /**
     * Whether the storage counts its changes and keeps the history by day.
     *
     * @return {@code true} if it does, see {@link #setTrackStatistics}
     */
    public boolean isTrackStatistics() {
        return trackStatistics;
    }

    /**
     * Whether the storage counts its changes and keeps the history by day (see {@link FileStorageInfo}). Off by
     * default: a save writes only the file and takes no lock, and {@link #getStorageInfo()} reads what is on the
     * disk, as an instance with statistics or an explicit {@link #rebuild()} wrote it.
     * <p>
     * On, a save or a delete counts the change in memory and a thread of the instance writes the counts every
     * {@link #setStatisticsFlushInterval flush interval}; instances and processes writing one root add up their
     * changes. Turn it on only for a long-lived instance that is {@link #close() closed}: each one holds its own
     * threads, one for the writes and, with a {@link #setRebuildTime time of the walk}, one for the walks. Changes
     * counted after the last write are lost when the process dies; the next walk of the tree corrects the totals.
     * <p>
     * The tracking starts with {@link #init()}, so set it before.
     *
     * @param trackStatistics {@code true} to count the changes
     */
    public void setTrackStatistics(boolean trackStatistics) {
        this.trackStatistics = trackStatistics;
    }

    /**
     * The clock of the statistics.
     *
     * @return the clock, see {@link #setClock}
     */
    public Clock getClock() {
        return clock;
    }

    /**
     * The clock that dates the changes and the walks of the statistics; the system clock by default. The files
     * keep the dates the file system gives them. Set it before {@link #init()}.
     *
     * @param clock the clock
     * @throws NullPointerException if it is {@code null}
     */
    public void setClock(Clock clock) {
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /**
     * The time zone of the days of the statistics.
     *
     * @return the zone, see {@link #setStatisticsZone}
     */
    public ZoneId getStatisticsZone() {
        return statisticsZone;
    }

    /**
     * The time zone in which the days of the statistics begin and end; the zone of the system by default. Set it
     * before {@link #init()}.
     *
     * @param statisticsZone the zone
     * @throws NullPointerException if it is {@code null}
     */
    public void setStatisticsZone(ZoneId statisticsZone) {
        this.statisticsZone = Objects.requireNonNull(statisticsZone, "statisticsZone");
    }

    /**
     * How often a storage that tracks statistics writes the changes it counted.
     *
     * @return the interval, see {@link #setStatisticsFlushInterval}
     */
    public Duration getStatisticsFlushInterval() {
        return statisticsFlushInterval;
    }

    /**
     * How often a storage that tracks statistics writes the changes it counted; 5 seconds by default. Set it before
     * {@link #init()}.
     *
     * @param statisticsFlushInterval the interval, positive
     * @throws IllegalArgumentException if it is {@code null}, zero or negative
     */
    public void setStatisticsFlushInterval(Duration statisticsFlushInterval) {
        if (statisticsFlushInterval == null || statisticsFlushInterval.compareTo(Duration.ZERO) <= 0) {
            throw new IllegalArgumentException("The flush interval must be positive: " + statisticsFlushInterval);
        }
        this.statisticsFlushInterval = statisticsFlushInterval;
    }

    /**
     * The time of day at which a storage that tracks statistics walks its tree.
     *
     * @return the time, or {@code null} for no automatic walks, see {@link #setRebuildTime}
     */
    public LocalTime getRebuildTime() {
        return rebuildTime;
    }

    /**
     * The time of day, in the {@link #setStatisticsZone zone of the statistics}, at which a storage that tracks
     * statistics walks its tree in the background (see {@link #rebuild()}); 03:00 by default. It also walks a minute
     * after {@link #init()} if it missed a walk: the last finished one is more than a day old, the statistics are
     * damaged or a version without them has written the root since. A walk stopped by {@link #close()} or failed is
     * not a walk done, so the next start catches up. These automatic walks of a root run at most once in 20 hours,
     * whichever instance or process runs them, not while another walk of the root runs in this process, and not
     * within 6 hours of the start of an automatic walk elsewhere that has not ended (after that its process is taken
     * for dead). {@code null} for no automatic walks at all. Set it before {@link #init()}.
     *
     * @param rebuildTime the time of day, or {@code null} for no automatic walks
     */
    public void setRebuildTime(LocalTime rebuildTime) {
        this.rebuildTime = rebuildTime;
    }

    /**
     * How long after {@link #init()} a storage that missed its walk walks its tree; a minute by default, so the walk
     * doesn't compete with the start of the application.
     */
    void setRebuildDelayAfterInit(Duration rebuildDelayAfterInit) {
        if (rebuildDelayAfterInit == null || rebuildDelayAfterInit.isNegative()) {
            throw new IllegalArgumentException("Not a delay: " + rebuildDelayAfterInit);
        }
        this.rebuildDelayAfterInit = rebuildDelayAfterInit;
    }

    /**
     * Stops the threads of the statistics and writes what they counted: an automatic walk under way stops at its next
     * file without writing its counts, only withdrawing its claim of the root so that the next start walks, and the
     * walks to come are dropped. It waits a few seconds at most for a thread
     * still busy. The storage goes on saving and deleting files; what it counts then is lost, and the next walk of
     * the tree corrects the totals. An explicit {@link #rebuild()} still runs. A second call does nothing.
     */
    @Override
    public void close() {
        FileStorageInfo info = storageInfo;
        if (info != null) {
            info.close();
        }
    }

    /**
     * How long a temporary file goes unwritten before {@link #rebuild()} deletes it.
     *
     * @return the age, see {@link #setTemporaryFileMaxAge}
     */
    public Duration getTemporaryFileMaxAge() {
        return temporaryFileMaxAge;
    }

    /**
     * How long a temporary file goes unwritten before {@link #rebuild()} takes it for the remains of a cut off save
     * and deletes it. A day by default: a save writes its file all the time, however slow its input.
     *
     * @param temporaryFileMaxAge the age, zero or more
     * @throws IllegalArgumentException if it is {@code null} or negative
     */
    public void setTemporaryFileMaxAge(Duration temporaryFileMaxAge) {
        if (temporaryFileMaxAge == null || temporaryFileMaxAge.isNegative()) {
            throw new IllegalArgumentException("Not an age: " + temporaryFileMaxAge);
        }
        this.temporaryFileMaxAge = temporaryFileMaxAge;
    }

    /**
     * Whether a save returns only after the file is on the disk.
     *
     * @return {@code true} if it does, see {@link #setSyncOnSave}
     */
    public boolean isSyncOnSave() {
        return syncOnSave;
    }

    /**
     * Whether {@link #save} returns only after the file is on the disk, so a power loss right after it can't leave
     * an empty or a half-written file. On by default; it costs a few milliseconds a save, more on slow disks.
     *
     * @param syncOnSave {@code true} to force every saved file to the disk
     */
    public void setSyncOnSave(boolean syncOnSave) {
        this.syncOnSave = syncOnSave;
    }

    /**
     * Writes the data of a saved file to the disk before it replaces the previous version. Called with
     * {@link #setSyncOnSave sync on save}.
     *
     * @param channel the channel of the new version, open for writing
     * @throws IOException if the data can't be forced: the save fails and the previous version stays
     */
    protected void forceFile(FileChannel channel) throws IOException {
        channel.force(true);
    }

    /**
     * Writes the entries of a directory to the disk, so a file renamed into it keeps its name after a power loss.
     * Does nothing on Windows, where a directory can't be opened as a file. Called with
     * {@link #setSyncOnSave sync on save} after the rename.
     *
     * @param directory the directory of a saved file, or a directory above it up to the root
     * @throws IOException if the directory can't be forced: the file is saved anyway, the failure is logged once and
     *                     this instance forces no directory any more
     */
    protected void forceDirectory(Path directory) throws IOException {
        if (windows) {
            return;
        }
        try (FileChannel channel = openDirectory(directory)) {
            channel.force(true);
        }
    }

    /**
     * Opens a directory to force it; a method of its own, so that the tests see what is forced on every system.
     */
    FileChannel openDirectory(Path directory) throws IOException {
        return FileChannel.open(directory, StandardOpenOption.READ);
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
        Path root = root();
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
            LOG.warn(e, "Can't write the directories of the storage {} to the disk; a file saved just before a power "
                    + "loss may be lost", rootDirectory);
        }
    }

    /**
     * The data file of an id under a root directory, laid out as this storage is set up: id 1234567 is
     * {@code <rootDirectory>/123/456/7.dt} with the defaults. The file may not exist.
     *
     * @param rootDirectory the root directory, as for {@link #setRootDirectory}
     * @param id            the id of the file, not {@code null}
     * @return the absolute path of the file
     * @throws NullPointerException if {@code id} is {@code null}
     */
    public File getFileForId(String rootDirectory, Long id) {
        Objects.requireNonNull(id, "id");
        String serializedId = serializeId(id);
        StringBuilder path = new StringBuilder(rootDirectory);

        for (int i = 0; i < serializedId.length(); i++) {
            if (i % maxSubdirNameLength == 0) {
                path.append('/');
            }
            path.append(serializedId.charAt(i));
        }

        path.append('.').append(datafileExtension);

        return new File(path.toString()).getAbsoluteFile();
    }

    /**
     * The id as the layout writes it: its decimal digits, with a minus for a negative id.
     *
     * @param id the id of a file, not {@code null}
     * @return the characters that {@link #getFileForId} cuts into directory names and the file name
     * @throws NullPointerException if {@code id} is {@code null}
     */
    public String serializeId(Long id) {
        return id.toString();
    }
}
