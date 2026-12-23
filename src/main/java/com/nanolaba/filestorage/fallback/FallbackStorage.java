package com.nanolaba.filestorage.fallback;

import com.nanolaba.filestorage.FileTail;
import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.IStorageInfo;
import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileNotFoundException;
import com.nanolaba.filestorage.gzip.GzipProxyStorage;
import com.nanolaba.filestorage.plain.FileStorage;
import com.nanolaba.filestorage.plain.RecordStorage;
import com.nanolaba.filestorage.util.IdLocks;
import com.nanolaba.filestorage.util.Sha256;
import com.nanolaba.logging.LOG;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.DigestInputStream;
import java.util.Arrays;
import java.util.Objects;
import java.util.stream.LongStream;
import java.util.stream.Stream;

/**
 * Moves a running application from one storage to another: from plain files to gzip, to another directory or volume, or
 * to another kind of storage. The application uses this storage instead of the old one, and {@link #migrate()} moves
 * the files meanwhile.
 * <p>
 * Every file is saved to the {@link #setPrimary primary}, the new storage, and deleted from the
 * {@link #setPrevious previous} one. A file is read from the primary storage, or from the previous one while it is not
 * moved yet. If a file is in both, as after a process that died between the two steps, the one in the primary storage
 * is the current version, and {@code migrate()} deletes the other. Once {@code migrate()} returns normally, the
 * application can go over to the primary storage alone.
 * <p>
 * A change of a file and its move wait for each other, which works inside one instance only: while the files move, one
 * instance in one process may change them. The primary storage should force its files to the disk, as a
 * {@link FileStorage} does by default: the original is deleted as soon as its copy is saved and checked.
 * <p>
 * {@link #getStorageInfo()} adds up the statistics of both storages. A moved file counts as deleted from one and saved to
 * the other on the day of the move: a storage can't be told an earlier date.
 * <p>
 * Set both storages, initialized, and call {@link #init()}; the other methods throw {@link IllegalStateException}
 * before that. This storage neither initializes nor closes the two.
 */
public class FallbackStorage implements IStorage {

    /**
     * So many files one after another don't fail each for a reason of its own: the disk is full or gone.
     */
    private static final int MAX_FAILURES_IN_A_ROW = 100;

    /**
     * Saving to one storage and deleting from the other are one step for an id, as is the move of a file.
     */
    private final IdLocks locks = new IdLocks();

    private IStorage primary;
    private IStorage previous;
    private volatile Opened opened;

    /**
     * The storages as {@link #init()} checked them.
     */
    private record Opened(IStorage primary, IStorage previous) {
    }

    /**
     * What to do in the storage that has the file.
     */
    private interface Lookup<T> {
        T in(IStorage storage) throws StorageException;
    }

    /**
     * A storage without its two storages: set the {@link #setPrimary primary} and the {@link #setPrevious previous}
     * one, then call {@link #init()}.
     */
    public FallbackStorage() {
    }

    /**
     * The new storage, which gets every saved file.
     *
     * @return the new storage, see {@link #setPrimary}
     */
    public IStorage getPrimary() {
        return primary;
    }

    /**
     * The new storage, which gets every saved file; required. A {@link FileStorage} needs a root directory of its own.
     *
     * @param primary the new storage, initialized
     */
    public void setPrimary(IStorage primary) {
        this.primary = primary;
    }

    /**
     * The old storage, whose files move to the new one.
     *
     * @return the old storage, see {@link #setPrevious}
     */
    public IStorage getPrevious() {
        return previous;
    }

    /**
     * The old storage, whose files move to the new one; required. It must be one that can delete its files.
     *
     * @param previous the old storage, initialized
     */
    public void setPrevious(IStorage previous) {
        this.previous = previous;
    }

    /**
     * Checks the two storages. Two that keep their files in the same place are refused, since every saved file would be
     * deleted as its own previous version: one storage on both sides or two of the same root directory, also under a
     * {@link GzipProxyStorage} or another {@code FallbackStorage}. It can't tell for storages outside this library.
     *
     * @throws StorageException if both keep their files in the same place, or their root directories can't be compared
     * @throws IllegalStateException if one of them is not set
     */
    public void init() throws StorageException {
        if (primary == null) {
            throw new IllegalStateException("The primary storage is not set");
        }
        if (previous == null) {
            throw new IllegalStateException("The previous storage is not set");
        }
        for (IStorage first : keepers(primary).toList()) {
            for (IStorage second : keepers(previous).toList()) {
                if (first == second || sameRoot(root(first), root(second))) {
                    throw new StorageException("The primary and the previous storage keep their files in the same "
                            + "place: every saved file would be deleted as its own previous version", null);
                }
            }
        }
        opened = new Opened(primary, previous);
    }

    /**
     * The storages that keep the files of a storage: itself, or those under a decorator.
     */
    private static Stream<IStorage> keepers(IStorage storage) {
        if (storage instanceof GzipProxyStorage) {
            return keepers(((GzipProxyStorage) storage).getOriginalStorage());
        }
        if (storage instanceof FallbackStorage) {
            return Stream.concat(keepers(((FallbackStorage) storage).primary),
                    keepers(((FallbackStorage) storage).previous));
        }
        return Stream.of(storage);
    }

    /**
     * The directory of a storage, or {@code null} if it has none.
     */
    private static Path root(IStorage storage) {
        String directory = storage instanceof FileStorage ? ((FileStorage) storage).getRootDirectory()
                : storage instanceof RecordStorage ? ((RecordStorage) storage).getRootDirectory() : null;
        return directory == null ? null : Paths.get(directory);
    }

    private static boolean sameRoot(Path first, Path second) throws StorageException {
        try {
            return first != null && second != null && Files.isSameFile(first, second);
        } catch (IOException e) {
            throw new StorageException("Can't compare the root directories " + first + " and " + second
                    + ": initialize the primary and the previous storage first", e, null);
        }
    }

    private Opened opened() {
        Opened storages = opened;
        if (storages == null) {
            throw new IllegalStateException("FallbackStorage.init() was not called");
        }
        return storages;
    }

    /**
     * Moves the files that are still in the previous storage to the primary one, while the application works. Each is
     * copied, the copy is read back and compared by its SHA-256, and then the original is deleted.
     * <p>
     * A file that can't be moved stays in the previous storage, where it is still read, and the others move on; the
     * failure is logged. After 100 failures in a row the migration ends: the storage fails, not the files. It also ends,
     * between two files, when its thread is interrupted. Run it again to move the rest.
     *
     * @return the number of files moved, when the previous storage has none left of those it had
     * @throws StorageException if a file could not be moved, the files can't be listed or the thread was interrupted; the
     *                          files moved until then stay moved
     * @throws IllegalStateException if {@link #init()} was not called
     */
    public long migrate() throws StorageException {
        Migration migration = new Migration(opened());
        migration.storages.previous().forEachId(migration::move);
        return migration.finish();
    }

    private final class Migration {

        private final Opened storages;
        private long moved;
        private long failed;
        private int failedInARow;
        private StorageException firstFailure;
        private Long firstFailedId;

        Migration(Opened storages) {
            this.storages = storages;
        }

        void move(Long id) throws StorageException {
            if (Thread.currentThread().isInterrupted()) {
                throw interrupted(null, id);
            }
            try {
                if (moveFile(storages, id)) {
                    moved++;
                }
                failedInARow = 0;
            } catch (StorageException e) {
                if (Thread.currentThread().isInterrupted()) {
                    // It closed the file being copied: nothing is wrong with the file.
                    throw interrupted(e, id);
                }
                LOG.warn(e, "Can't move the file {} from the previous storage", id);
                failed++;
                failedInARow++;
                if (firstFailure == null) {
                    firstFailure = e;
                    firstFailedId = id;
                }
                if (failedInARow == MAX_FAILURES_IN_A_ROW) {
                    throw new StorageException("The migration has stopped after " + failedInARow + " failures in a row, "
                            + moved + " files moved: run it again when the storages work", e, id);
                }
            }
        }

        private StorageException interrupted(StorageException cause, Long id) {
            return new StorageException("The migration was interrupted, " + moved
                    + " files moved: run it again to move the rest", cause, id);
        }

        long finish() throws StorageException {
            if (failed > 0) {
                throw new StorageException(moved + " files moved from the previous storage; " + failed
                        + " could not be moved and stay there, see the log", firstFailure, firstFailedId);
            }
            LOG.info("Moved {} files from the previous storage", moved);
            return moved;
        }
    }

    /**
     * Moves a file; {@code false} if there was nothing to move.
     */
    private boolean moveFile(Opened storages, Long id) throws StorageException {
        return locks.withLock(id, () -> {
            if (storages.primary().isExists(id)) {
                // Left by a process that died between two steps. The new version may be a copy that was never checked,
                // so it is read to its end before the only other one is deleted.
                sha256(storages.primary(), id);
                storages.previous().delete(id);
                return false;
            }
            InputStream original;
            try {
                original = storages.previous().readAsStream(id);
            } catch (StorageFileNotFoundException e) {
                return false; // deleted or moved since it was listed
            }
            SaveResult copy = storages.primary().save(id, original);
            try {
                if (!sha256(storages.primary(), id).equals(copy.getSha256())) {
                    throw new StorageException("The copy of file for id '" + id + "' differs from the original", id);
                }
            } catch (StorageException | RuntimeException e) {
                // A bad copy would hide the original.
                try {
                    storages.primary().delete(id);
                } catch (StorageException | RuntimeException deleting) {
                    e.addSuppressed(deleting);
                }
                throw e;
            }
            storages.previous().delete(id);
            return true;
        });
    }

    private static String sha256(IStorage storage, Long id) throws StorageException {
        try (DigestInputStream in = Sha256.digesting(storage.readAsStream(id))) {
            in.transferTo(OutputStream.nullOutputStream());
            return Sha256.hex(in.getMessageDigest());
        } catch (IOException e) {
            throw new StorageException("Can't read file for id '" + id + "'", e, id);
        }
    }

    /**
     * {@inheritDoc}
     * <p>
     * Saves to the primary storage, then deletes the replaced version from the previous one. If that fails, it is only
     * logged: the new version is saved and hides the old one.
     *
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws IllegalStateException if {@link #init()} was not called
     */
    @Override
    public SaveResult save(Long id, InputStream in) throws StorageException {
        Opened storages = openedFor(id, in);
        return locks.withLock(id, () -> {
            SaveResult result = storages.primary().save(id, in);
            deleteReplaced(storages, id);
            return result;
        });
    }

    /**
     * The storages for a save, or the reason why there can't be one, which closes the input as every failed save does.
     */
    private Opened openedFor(Long id, InputStream in) {
        try {
            Objects.requireNonNull(id, "id");
            return opened();
        } catch (RuntimeException e) {
            try {
                in.close();
            } catch (IOException | RuntimeException closing) {
                e.addSuppressed(closing);
            }
            throw e;
        }
    }

    /**
     * {@inheritDoc}
     * <p>
     * Saves to the primary storage, as {@link #save} does.
     *
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws UnsupportedOperationException if the primary storage can't save from a writer
     * @throws IllegalStateException if {@link #init()} was not called
     */
    @Override
    public SaveResult write(Long id, ContentWriter writer) throws StorageException {
        Objects.requireNonNull(id, "id");
        Opened storages = opened();
        return locks.withLock(id, () -> {
            SaveResult result = storages.primary().write(id, writer);
            deleteReplaced(storages, id);
            return result;
        });
    }

    /**
     * {@inheritDoc}
     * <p>
     * Stages the file in the primary storage; the commit also deletes the replaced version from the previous one, as
     * {@link #save} does.
     *
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws UnsupportedOperationException if the primary storage can't stage a file
     * @throws IllegalStateException if {@link #init()} was not called
     */
    @Override
    public StagedSave stage(Long id, InputStream in) throws StorageException {
        Opened storages = openedFor(id, in);
        StagedSave staged = storages.primary().stage(id, in);
        return new StagedSave() {
            @Override
            public SaveResult getResult() {
                return staged.getResult();
            }

            @Override
            public void commit() throws StorageException {
                locks.withLock(id, () -> {
                    staged.commit();
                    deleteReplaced(storages, id);
                    return null;
                });
            }

            @Override
            public void discard() {
                staged.discard();
            }
        };
    }

    private static void deleteReplaced(Opened storages, Long id) {
        try {
            storages.previous().delete(id);
        } catch (StorageException | RuntimeException e) {
            LOG.warn(e, "The replaced version of the file {} stays in the previous storage: it can't be deleted; the "
                    + "new version hides it", id);
        }
    }

    /**
     * {@inheritDoc}
     * <p>
     * Deletes it from the previous storage first: the other way round, a delete that stops half way would bring an old
     * version back.
     *
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws IllegalStateException if {@link #init()} was not called
     */
    @Override
    public void delete(Long id) throws StorageException {
        Objects.requireNonNull(id, "id");
        Opened storages = opened();
        locks.withLock(id, () -> {
            storages.previous().delete(id);
            storages.primary().delete(id);
            return null;
        });
    }

    /**
     * Looks into the primary storage, then into the previous one, and once more into the primary one: the file may have
     * moved between the two looks. It never moves back, so three looks are enough.
     */
    private <T> T find(Lookup<T> lookup) throws StorageException {
        Opened storages = opened();
        try {
            return lookup.in(storages.primary());
        } catch (StorageFileNotFoundException notInPrimary) {
            try {
                return lookup.in(storages.previous());
            } catch (StorageFileNotFoundException notInPrevious) {
                return lookup.in(storages.primary());
            }
        }
    }

    @Override
    public InputStream readAsStream(Long id) throws StorageException {
        return find(storage -> storage.readAsStream(id));
    }

    @Override
    public void read(Long id, OutputStream out) throws StorageException {
        find(storage -> {
            storage.read(id, out);
            return null;
        });
    }

    /**
     * {@inheritDoc}
     *
     * @throws UnsupportedOperationException if the storage that has the file can't read its end alone
     */
    @Override
    public FileTail readTail(Long id, int maxBytes) throws StorageException {
        return find(storage -> storage.readTail(id, maxBytes));
    }

    @Override
    public long size(Long id) throws StorageException {
        Opened storages = opened();
        if (!storages.primary().isExists(id)) {
            long size = storages.previous().size(id);
            if (size != 0) {
                return size;
            }
        }
        // There, missing, or moved between the two looks.
        return storages.primary().size(id);
    }

    @Override
    public boolean isExists(Long id) throws StorageException {
        Opened storages = opened();
        return storages.primary().isExists(id) || storages.previous().isExists(id)
                || storages.primary().isExists(id); // moved between the two looks
    }

    /**
     * {@inheritDoc}
     * <p>
     * Lists the previous storage before it visits a file, and holds these ids in memory, eight bytes each: a file that
     * moves during the walk is visited once.
     */
    @Override
    public void forEachId(IdAction action) throws StorageException {
        Opened storages = opened();
        LongStream.Builder listed = LongStream.builder();
        storages.previous().forEachId(listed::add);
        long[] notMoved = listed.build().sorted().toArray();
        for (long id : notMoved) {
            action.accept(id);
        }
        storages.primary().forEachId(id -> {
            if (Arrays.binarySearch(notMoved, id) < 0) {
                action.accept(id);
            }
        });
    }

    /**
     * Recounts the statistics of both storages.
     *
     * @throws StorageException if the files can't be counted or the statistics can't be written
     */
    @Override
    public void rebuild() throws StorageException {
        Opened storages = opened();
        storages.primary().rebuild();
        storages.previous().rebuild();
    }

    /**
     * {@inheritDoc}
     * <p>
     * The numbers of both storages added up, in bytes as each of them keeps the files; the zone and the volume are those
     * of the primary one.
     */
    @Override
    public IStorageInfo getStorageInfo() throws StorageException {
        Opened storages = opened();
        return new FallbackStorageInfo(storages.primary().getStorageInfo(), storages.previous().getStorageInfo());
    }
}
