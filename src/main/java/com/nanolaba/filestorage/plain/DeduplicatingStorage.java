package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.FileTail;
import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileDamagedException;
import com.nanolaba.filestorage.StorageFileNotFoundException;
import com.nanolaba.filestorage.util.HashingOutputStream;
import com.nanolaba.filestorage.util.IdLocks;
import com.nanolaba.logging.LOG;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.FileTime;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.LongStream;

/**
 * Stores equal files once: a content is kept under its SHA-256, and an id only refers to it. It is for files that come
 * again and again, such as a template or a scan attached to many letters; a copy costs a reference of 128 bytes.
 * <pre>
 * &lt;root&gt;/contents/ab/cd/abcd….dt   the content with this SHA-256
 * &lt;root&gt;/references/             the hash and the size for every id, a {@link RecordStorage}
 * </pre>
 * {@link #delete} and a save over an existing file change the reference only. The contents that no file refers to any
 * more are deleted by {@link #rebuild()}, which the application calls when it likes, say every night; nothing calls it by
 * itself. There are no counters of references, which would be wrong after a crash.
 * <p>
 * <b>The references are data</b>: without them nobody knows which file a content is. Back them up before the contents,
 * and not while {@code rebuild()} runs. If they were lost, put them back from a backup before the next
 * {@code rebuild()}, which would take the contents for garbage.
 * <p>
 * A {@link com.nanolaba.filestorage.gzip.GzipProxyStorage} works over it, since equal files give equal {@code .gz}
 * files; under an {@link com.nanolaba.filestorage.encrypted.EncryptedProxyStorage} no copy is ever found, since a file
 * is encrypted in another way every time.
 * <p>
 * Several processes may read a root, but only one instance in one process may write to it.
 * <p>
 * Configure it with the setters and call {@link #init()} before use; the other methods throw
 * {@link IllegalStateException} before that. There is nothing to close.
 */
public class DeduplicatingStorage implements IStorage {

    /**
     * A reference takes up to {@link ContentReference#MAX_LENGTH} bytes and the 5 of a record.
     */
    private static final int REFERENCE_RECORD_SIZE = 128;
    /**
     * How long a content without a file and a temporary file are spared: a save that stores a content before its
     * reference, or that is still writing, is a matter of minutes.
     */
    private static final Duration SPARED = Duration.ofDays(1);
    private static final int BUFFER_SIZE = 64 * 1024;

    private static final String CONTENTS = "contents";
    private static final String REFERENCES = "references";
    private static final String HASH = "SHA-256";

    Clock clock = Clock.systemUTC();
    DirectorySync directorySync = new DirectorySync();

    /**
     * By the first eight bytes of a hash: storing a content and its reference, and sweeping it, are one step.
     */
    private final IdLocks locks = new IdLocks();

    private String rootDirectory;
    private boolean createRootDirectory = true;
    private boolean syncOnSave = true;
    private IStorage references;
    private volatile Opened opened;

    /**
     * The settings as {@link #init()} checked them.
     *
     * @param forcedDirectories the directories of contents whose own names this instance has forced to the disk
     */
    private record Opened(Path root, ContentFiles contents, IStorage references, boolean sync,
                          Set<Path> forcedDirectories) {
    }

    /**
     * A storage without a root: set the {@link #setRootDirectory root directory}, then call {@link #init()}.
     */
    public DeduplicatingStorage() {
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
     * The storage of the references, if it is not the one inside the root.
     *
     * @return the storage, or {@code null} for the one inside the root, see {@link #setReferences}
     */
    public IStorage getReferences() {
        return references;
    }

    /**
     * Another storage for the references: by default they are records in {@code <root>/references}, which suits ids that
     * are mostly consecutive. The storage of the references needs up to 83 bytes for each id, keeps nothing else, and is
     * initialized before this one. Whether the references are inside the root is kept there, and {@link #init()} refuses
     * the other way.
     *
     * @param references the storage of the references, or {@code null} for the one inside the root
     */
    public void setReferences(IStorage references) {
        this.references = references;
    }

    /**
     * Whether a save returns only once it is on the disk.
     *
     * @return {@code true} if it does, see {@link #setSyncOnSave}
     */
    public boolean isSyncOnSave() {
        return syncOnSave;
    }

    /**
     * Whether a save returns only once the content is on the disk, and before its reference is; on by default. The
     * references inside the root are forced to the disk in the same way, another {@link #setReferences storage of the
     * references} as it is set up itself. {@link #init()} takes the setting over.
     *
     * @param syncOnSave {@code true} to force every save to the disk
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
     * #setCreateRootDirectory allowed}, and checks that it holds a storage of this kind with its references where they
     * are looked for. An existing storage is not written.
     *
     * @throws StorageException if the root directory is not set, is missing and may not be created or can't be, holds
     *                          another storage, or keeps its references elsewhere; if the references of an existing
     *                          storage are missing
     */
    public void init() throws StorageException {
        Path root = StorageRoot.open(rootDirectory, createRootDirectory);
        ContentFiles contents = new ContentFiles(root.resolve(CONTENTS));
        try {
            Properties kept = StorageRoot.format(root);
            boolean created = kept == null;
            if (!created) {
                check(root, kept);
            }
            IStorage places = references != null ? references : referencesInside(root, created);
            if (created) {
                Files.createDirectories(contents.directory());
                Properties format = new Properties();
                format.setProperty(CONTENTS, HASH);
                format.setProperty(REFERENCES, placeOfReferences());
                StorageLayout.store(root, format);
                directorySync.force(root);
            }
            opened = new Opened(root, contents, places, syncOnSave, ConcurrentHashMap.newKeySet());
        } catch (IOException | DirectoryIteratorException e) {
            throw new StorageException("Can't open the storage in " + root, e, null);
        }
    }

    private void check(Path root, Properties kept) throws StorageException {
        if (!HASH.equals(kept.getProperty(CONTENTS))) {
            throw new StorageException("The storage in " + root + " is not a DeduplicatingStorage, see its "
                    + StorageLayout.FILENAME, null);
        }
        String place = kept.getProperty(REFERENCES);
        if (!placeOfReferences().equals(place)) {
            throw new StorageException("The storage in " + root + " keeps its references " + place + " (see "
                    + StorageLayout.FILENAME + "), but this DeduplicatingStorage is set up for references "
                    + placeOfReferences(), null);
        }
    }

    private String placeOfReferences() {
        return references == null ? "inside" : "outside";
    }

    /**
     * The records in the root. If the storage exists and they don't, they are lost, and an empty storage in their place
     * would make garbage of all contents.
     */
    private RecordStorage referencesInside(Path root, boolean create) throws StorageException {
        RecordStorage records = new RecordStorage();
        records.setRootDirectory(root.resolve(REFERENCES).toString());
        records.setCreateRootDirectory(create);
        records.setRecordSize(REFERENCE_RECORD_SIZE);
        records.setSyncOnSave(syncOnSave);
        records.init();
        return records;
    }

    private Opened opened() {
        Opened storage = opened;
        if (storage == null) {
            throw new IllegalStateException("DeduplicatingStorage.init() was not called");
        }
        return storage;
    }

    /**
     * The storage of the references in use.
     */
    IStorage references() {
        return opened().references();
    }

    /**
     * Forces a file to the disk; a method of its own, so that the tests see it and make it fail.
     */
    void forceFile(FileChannel channel) throws IOException {
        channel.force(true);
    }

    /**
     * Deletes a content or a temporary file; a method of its own, so that a test makes it fail on every system.
     */
    void deleteFile(Path file) throws IOException {
        Files.delete(file);
    }

    /**
     * Gives a content the time of now; a method of its own, so that a test makes it fail on every system.
     */
    void renew(Path file) throws IOException {
        Files.setLastModifiedTime(file, FileTime.from(clock.instant()));
    }

    private static StorageException cantSave(Long id, IOException e) {
        return new StorageException("Can't save file for id '" + id + "'", e, id);
    }

    private static StorageException cantRead(Long id, IOException e) {
        return new StorageException("Can't read file for id '" + id + "'", e, id);
    }

    static StorageException cantList(Path root, IOException e) {
        return new StorageException("Can't list the contents of the storage in " + root, e, null);
    }

    /**
     * The first eight bytes of a hash. Contents that share them would wait for each other and spare each other from the
     * sweep, which harms nobody.
     */
    private static long prefix(String sha256) {
        return Long.parseUnsignedLong(sha256.substring(0, 16), 16);
    }

    /**
     * {@inheritDoc}
     * <p>
     * A content that is stored already is written to a temporary file and hashed, but not stored again.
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
        try (StagedSave staged = stageWith(opened(), id, writer)) {
            staged.commit();
            return staged.getResult();
        } catch (IOException e) {
            throw cantSave(id, e);
        }
    }

    /**
     * {@inheritDoc}
     * <p>
     * Writes a temporary file, which {@link StagedSave#commit()} makes the content or deletes, if there is one already.
     * A temporary file left by a process that died is deleted by {@link #rebuild()} after a day.
     *
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws IllegalStateException if {@link #init()} was not called
     */
    @Override
    public StagedSave stage(Long id, InputStream in) throws StorageException {
        Staged staged = null;
        try (in) {
            Objects.requireNonNull(id, "id");
            staged = stageWith(opened(), id, out -> copy(in, out));
        } catch (IOException e) {
            if (staged != null) {
                staged.discard(); // the input could not be closed
            }
            throw cantSave(id, e);
        }
        return staged;
    }

    private Staged stageWith(Opened storage, Long id, ContentWriter writer) throws IOException {
        Path temp = storage.contents().newTemporaryFile();
        try (FileChannel channel = FileChannel.open(temp, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            HashingOutputStream out = new HashingOutputStream(Channels.newOutputStream(channel));
            writer.writeTo(out);
            SaveResult result = out.result();
            ContentReference reference = new ContentReference(result.getSha256(), result.getBytesSaved());
            // A copy is about to be deleted, and its content is on the disk already.
            boolean force = storage.sync() && !isStored(storage, reference);
            if (force) {
                forceFile(channel);
            }
            return new Staged(storage, id, temp, force, reference, result);
        } catch (IOException | RuntimeException e) {
            deleteQuietly(temp);
            throw e;
        }
    }

    private static void copy(InputStream in, OutputStream out) throws IOException {
        byte[] buffer = new byte[BUFFER_SIZE];
        for (int n; (n = in.read(buffer)) != -1; ) {
            out.write(buffer, 0, n);
        }
    }

    private static void deleteQuietly(Path temp) {
        try {
            Files.deleteIfExists(temp);
        } catch (IOException ignored) {
            // rebuild() deletes it later.
        }
    }

    /**
     * Whether the content is there in full: one that a power loss cut off is stored again.
     */
    private static boolean isStored(Opened storage, ContentReference reference) {
        try {
            return Files.size(storage.contents().file(reference.sha256())) == reference.size();
        } catch (IOException e) {
            return false;
        }
    }

    /**
     * A content in a temporary file.
     */
    private final class Staged implements StagedSave {

        private final Opened storage;
        private final Long id;
        private final Path temp;
        private final boolean forced;
        private final ContentReference reference;
        private final SaveResult result;
        private boolean committed;
        private boolean discarded;

        Staged(Opened storage, Long id, Path temp, boolean forced, ContentReference reference, SaveResult result) {
            this.storage = storage;
            this.id = id;
            this.temp = temp;
            this.forced = forced;
            this.reference = reference;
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
            locks.withLock(prefix(reference.sha256()), () -> {
                try {
                    storeContent();
                } catch (IOException e) {
                    throw cantSave(id, e);
                }
                storage.references().save(id, new ByteArrayInputStream(reference.toBytes()));
                return null;
            });
            committed = true;
        }

        /**
         * Makes the temporary file the content, or deletes it if the content is there. In both cases the content has the
         * time of now, which keeps the sweep off until the reference is there.
         */
        private void storeContent() throws IOException {
            Path file = storage.contents().file(reference.sha256());
            if (isStored(storage, reference) && isRenewed(file)) {
                deleteQuietly(temp);
                return;
            }
            if (storage.sync() && !forced) {
                // There was a content when the file was staged, and it is gone.
                try (FileChannel channel = FileChannel.open(temp, StandardOpenOption.WRITE)) {
                    forceFile(channel);
                }
            }
            Path directory = Files.createDirectories(file.getParent());
            renew(temp);
            AtomicMove.replace(temp, file);
            if (storage.sync()) {
                directorySync.force(directory);
                // Its own name, once: another thread that finds the directory there must not return earlier.
                if (!storage.forcedDirectories().contains(directory)) {
                    directorySync.force(directory.getParent());
                    directorySync.force(storage.contents().directory());
                    storage.forcedDirectories().add(directory);
                }
            }
        }

        /**
         * A file of another user can't be given a time, but it can be replaced.
         */
        private boolean isRenewed(Path file) {
            try {
                renew(file);
                return true;
            } catch (IOException e) {
                return false;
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
     * What the id refers to.
     */
    private static ContentReference reference(Opened storage, Long id) throws StorageException {
        byte[] bytes;
        try (InputStream in = storage.references().readAsStream(id)) {
            bytes = in.readNBytes(ContentReference.MAX_LENGTH + 1);
        } catch (IOException e) {
            throw cantRead(id, e);
        }
        ContentReference reference = ContentReference.parse(bytes);
        if (reference == null) {
            throw new StorageFileDamagedException(id, new IOException("The reference is not a SHA-256 and a size"));
        }
        return reference;
    }

    /**
     * Opens a content.
     *
     * @param <T> what the file is opened as
     */
    private interface Opening<T> {
        T open(Path file) throws IOException;
    }

    private <T> T open(Long id, Opening<T> opening) throws StorageException {
        Opened storage = opened();
        ContentReference missing = null;
        while (true) {
            ContentReference reference = reference(storage, id);
            Path file = storage.contents().file(reference.sha256());
            try {
                long size = Files.size(file);
                if (size != reference.size()) {
                    throw new StorageFileDamagedException(id, new IOException("The content " + file + " has " + size
                            + " bytes instead of " + reference.size()));
                }
                return opening.open(file);
            } catch (NoSuchFileException e) {
                // The file may have been replaced since its reference was read, and the old content swept.
                if (reference.equals(missing)) {
                    throw new StorageFileDamagedException(id, e);
                }
                missing = reference;
            } catch (IOException e) {
                throw cantRead(id, e);
            }
        }
    }

    @Override
    public void read(Long id, OutputStream out) throws StorageException {
        try (InputStream in = readAsStream(id)) {
            copy(in, out);
        } catch (IOException e) {
            throw cantRead(id, e);
        }
    }

    /**
     * {@inheritDoc}
     * <p>
     * A content that is missing or has another size than it was saved with is a damaged file; the hash is not checked.
     *
     * @throws IllegalStateException if {@link #init()} was not called
     */
    @Override
    public InputStream readAsStream(Long id) throws StorageException {
        return open(id, Files::newInputStream);
    }

    /**
     * {@inheritDoc}
     *
     * @throws IllegalStateException if {@link #init()} was not called
     */
    @Override
    public FileTail readTail(Long id, int maxBytes) throws StorageException {
        return open(id, content -> {
            try (SeekableByteChannel file = Files.newByteChannel(content)) {
                long size = file.size();
                int length = (int) Math.min(maxBytes, size);
                file.position(size - length);
                return new FileTail(size, Channels.newInputStream(file).readNBytes(length));
            }
        });
    }

    /**
     * {@inheritDoc}
     * <p>
     * Deletes the reference; the content is left to {@link #rebuild()}, which knows whether another file refers to it.
     *
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws IllegalStateException if {@link #init()} was not called
     */
    @Override
    public void delete(Long id) throws StorageException {
        references().delete(id);
    }

    /**
     * {@inheritDoc}
     * <p>
     * Known from the reference, without a look at the content.
     *
     * @throws IllegalStateException if {@link #init()} was not called
     */
    @Override
    public long size(Long id) throws StorageException {
        try {
            return reference(opened(), id).size();
        } catch (StorageFileNotFoundException e) {
            return 0;
        }
    }

    @Override
    public boolean isExists(Long id) throws StorageException {
        return references().isExists(id);
    }

    @Override
    public void forEachId(IdAction action) throws StorageException {
        references().forEachId(action);
    }

    /**
     * Deletes the contents that no file refers to any more, while the application works. One that was saved within the
     * last day is spared, since its reference may be on the way, and so are the temporary files of that time.
     * <p>
     * It reads all references first. If one of them can't be read, or if there are contents but no file at all, nothing
     * is deleted: that is how lost references look. A content that can't be deleted is logged and left for the next time.
     * It takes 8 bytes of memory for each file while it runs. No other instance or process may save files meanwhile.
     *
     * @throws StorageException if a reference can't be read, or the references or the contents can't be listed
     * @throws IllegalStateException if {@link #init()} was not called
     */
    @Override
    public void rebuild() throws StorageException {
        Opened storage = opened();
        Instant before = clock.instant().minus(SPARED);
        long[] referred = referredContents(storage);
        try {
            long contents = referred.length == 0 ? storage.contents().count() : 0;
            if (contents > 0) {
                LOG.warn("The storage in {} has {} contents and no files: nothing is deleted, since it looks the same "
                        + "when the references are lost", storage.root(), contents);
                return;
            }
            sweep(storage, referred, before);
        } catch (IOException e) {
            throw cantList(storage.root(), e);
        }
    }

    /**
     * The {@link #prefix prefixes} of the contents that files refer to, sorted.
     */
    private static long[] referredContents(Opened storage) throws StorageException {
        LongStream.Builder prefixes = LongStream.builder();
        storage.references().forEachId(id -> {
            try {
                prefixes.add(prefix(reference(storage, id).sha256()));
            } catch (StorageFileNotFoundException e) {
                // Deleted since it was listed.
            } catch (StorageException e) {
                throw new StorageException("Can't read the reference of the file " + id + ": no content is deleted, "
                        + "since it could be the one the file refers to", e, id);
            }
        });
        return prefixes.build().sorted().distinct().toArray();
    }

    private void sweep(Opened storage, long[] referred, Instant before) throws IOException {
        try (DirectoryStream<Path> files = Files.newDirectoryStream(storage.contents().directory(),
                "*" + ContentFiles.TEMP_SUFFIX)) {
            for (Path temp : files) {
                deleteOld(temp, before);
            }
        } catch (DirectoryIteratorException e) {
            throw e.getCause();
        }
        long[] deleted = new long[2];
        storage.contents().forEach((sha256, file, size) -> {
            long prefix = prefix(sha256);
            if (Arrays.binarySearch(referred, prefix) < 0 && locks.withLock(prefix, () -> deleteOld(file, before))) {
                deleted[0]++;
                deleted[1] += size;
            }
        });
        if (deleted[0] > 0) {
            LOG.info("Deleted {} contents of {} bytes, which no file refers to, from the storage in {}", deleted[0],
                    deleted[1], storage.root());
        }
    }

    /**
     * Deletes a file that nobody has written or renewed since then. The time is read here, under the lock of the
     * content: a save may have renewed it a moment ago.
     */
    private boolean deleteOld(Path file, Instant before) {
        try {
            if (!Files.getLastModifiedTime(file).toInstant().isBefore(before)) {
                return false;
            }
            deleteFile(file);
            return true;
        } catch (NoSuchFileException e) {
            // A save has renamed its temporary file since the files were listed.
            return false;
        } catch (IOException e) {
            LOG.warn(e, "Can't delete {}, which no file refers to", file);
            return false;
        }
    }

    /**
     * {@inheritDoc}
     * <p>
     * Its methods count the files and the contents on every call; there is no history by day.
     *
     * @throws IllegalStateException if {@link #init()} was not called
     */
    @Override
    public DeduplicatingStorageInfo getStorageInfo() {
        Opened storage = opened();
        return new DeduplicatingStorageInfo(this, storage.root(), storage.contents());
    }
}
