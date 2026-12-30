package com.nanolaba.filestorage.gzip;

import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.IStorageInfo;
import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileDamagedException;
import com.nanolaba.filestorage.StorageFileNotFoundException;
import com.nanolaba.filestorage.util.HashingOutputStream;
import com.nanolaba.filestorage.util.IdLocks;
import com.nanolaba.filestorage.util.Sha256;
import com.nanolaba.logging.LOG;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.security.DigestInputStream;
import java.util.Objects;
import java.util.zip.Deflater;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/**
 * Keeps the files gzip-compressed in another storage, the {@link #setOriginalStorage original storage}.
 * <p>
 * {@link #size} is the size of the uncompressed file, read from the end of the stored one. A large file that a version
 * before 1.1 saved doesn't have it there, and neither can it be read from an original storage without
 * {@link IStorage#readTail}: such a file is decompressed to find its size, unless it is kept in the optional
 * {@link #setFilesizeStorage filesize storage}. {@link #getStorageInfo()} is the one of the original storage, so its
 * total size is the compressed one.
 */
public class GzipProxyStorage implements IStorage {

    /**
     * Saving a file and keeping or deleting its size are one step for an id, so a kept size is always the size of the
     * stored version.
     */
    private final IdLocks locks = new IdLocks();

    private int bufferSize = 64 * 1024;
    private int compressionLevel = Deflater.DEFAULT_COMPRESSION;
    private boolean skipIncompressible = true;
    private IStorage originalStorage;
    private IStorage filesizeStorage;

    /**
     * A storage with the defaults: set the {@link #setOriginalStorage original storage}, then call {@link #init()}.
     */
    public GzipProxyStorage() {
    }

    /**
     * The storage that keeps the compressed files.
     *
     * @return the original storage, see {@link #setOriginalStorage}
     */
    public IStorage getOriginalStorage() {
        return originalStorage;
    }

    /**
     * The storage that keeps the compressed files; required. A {@link com.nanolaba.filestorage.plain.FileStorage}
     * there usually has the data file extension {@code gz}. This storage neither initializes nor closes it.
     *
     * @param originalStorage the storage of the compressed files
     */
    public void setOriginalStorage(IStorage originalStorage) {
        this.originalStorage = originalStorage;
    }

    /**
     * The size of the buffers that read, compress and decompress.
     *
     * @return the size in bytes, see {@link #setBufferSize}
     */
    public int getBufferSize() {
        return bufferSize;
    }

    /**
     * The size of the buffers that read, compress and decompress; 64 KB by default. The first buffer of a save is
     * also the sample that decides whether the file is {@link #setSkipIncompressible incompressible}.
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
     * The compression level of the saved files.
     *
     * @return the level, see {@link #setCompressionLevel}
     */
    public int getCompressionLevel() {
        return compressionLevel;
    }

    /**
     * The compression level of the saved files: from {@link Deflater#BEST_SPEED} (1) to
     * {@link Deflater#BEST_COMPRESSION} (9); the default is {@link Deflater#DEFAULT_COMPRESSION}, which is 6. Level 9
     * compressed Java sources almost 3 times slower than level 6 for files 1% smaller. Files saved with any level are
     * read the same way.
     *
     * @param compressionLevel from 1 to 9, {@link Deflater#DEFAULT_COMPRESSION} (-1), or
     *                         {@link Deflater#NO_COMPRESSION} (0) to store the files without compressing them
     * @throws IllegalArgumentException if it is not from -1 to 9
     */
    public void setCompressionLevel(int compressionLevel) {
        if (compressionLevel < Deflater.DEFAULT_COMPRESSION || compressionLevel > Deflater.BEST_COMPRESSION) {
            throw new IllegalArgumentException("The compression level must be from -1 to 9: " + compressionLevel);
        }
        this.compressionLevel = compressionLevel;
    }

    /**
     * Whether a file whose first buffer does not compress is stored without compressing.
     *
     * @return {@code true} if it is, see {@link #setSkipIncompressible}
     */
    public boolean isSkipIncompressible() {
        return skipIncompressible;
    }

    /**
     * Whether a file whose first {@link #setBufferSize buffer} does not compress, such as a JPEG, a ZIP or an
     * office document, is stored without compressing, which saves the CPU for no loss of space. On by default.
     * The stored file is a standard gzip either way, read by every version.
     *
     * @param skipIncompressible {@code true} to store a file whose first buffer compresses by less than 3% without
     *                           compressing it; see {@link GzipCompressingInputStream}
     */
    public void setSkipIncompressible(boolean skipIncompressible) {
        this.skipIncompressible = skipIncompressible;
    }

    private GzipCompressingInputStream compressing(InputStream in) {
        return new GzipCompressingInputStream(in, compressionLevel, bufferSize, skipIncompressible);
    }

    /**
     * The storage that keeps the uncompressed sizes of the files.
     *
     * @return the filesize storage, or {@code null} if there is none, see {@link #setFilesizeStorage}
     */
    public IStorage getFilesizeStorage() {
        return filesizeStorage;
    }

    /**
     * The storage that keeps, as decimal text under the same id, the uncompressed sizes {@link #size} can't read from
     * the end of the files, so that it doesn't decompress them each time; optional, {@code null} by default. These
     * are the files of about 4 MB and more saved by versions before 1.1 and all the files of an original storage that
     * can't {@link IStorage#readTail read the end of a file}. A save deletes the size of the version it replaces, so
     * an application can go back to an older version, which reads the sizes from here only. A
     * {@link com.nanolaba.filestorage.plain.RecordStorage} keeps them in a few files, not in one for each.
     * <p>
     * Over a read-only root it may be read-only too: then {@code size()} finds a missing size by decompressing and
     * doesn't keep it. This storage neither initializes nor closes it.
     *
     * @param filesizeStorage the storage of the sizes, or {@code null} for none
     */
    public void setFilesizeStorage(IStorage filesizeStorage) {
        this.filesizeStorage = filesizeStorage;
    }

    /**
     * Checks the settings; call it once they are set. It doesn't initialize the original storage or the filesize
     * storage.
     *
     * @throws IllegalStateException if the original storage is not set
     */
    public void init() {
        if (originalStorage == null) {
            throw new IllegalStateException("The original storage is not set");
        }
    }

    @Override
    public void rebuild() throws StorageException {
        originalStorage.rebuild();
    }

    /**
     * {@inheritDoc}
     * <p>
     * Compresses the stream into the original storage as it is read, on the calling thread. The result counts and
     * hashes the uncompressed bytes.
     *
     * @throws NullPointerException if {@code id} is {@code null}
     */
    @Override
    public SaveResult save(Long id, InputStream in) throws StorageException {
        try {
            Objects.requireNonNull(id, "id");
        } catch (RuntimeException e) {
            closeQuietly(in, e);
            throw e;
        }
        return locks.withLock(id, () -> {
            InputStream opened = in;
            try {
                DigestInputStream hashed = Sha256.digesting(in);
                GzipCompressingInputStream gzip = compressing(hashed);
                opened = gzip;
                if (filesizeStorage != null) {
                    // Gone before the file is replaced: if the process dies before the new size is kept, size()
                    // finds it from the file instead of returning the size of the previous version.
                    filesizeStorage.delete(id);
                }
                originalStorage.save(id, gzip);
                keepSizeUnlessInFile(id, gzip.getBytesRead());
                return new SaveResult(gzip.getBytesRead(), Sha256.hex(hashed.getMessageDigest()));
            } catch (StorageException e) {
                closeQuietly(opened, e);
                throw new StorageException("Can't save file", e, id);
            } catch (RuntimeException e) {
                closeQuietly(opened, e);
                throw e;
            }
        });
    }

    /**
     * {@inheritDoc}
     * <p>
     * Compresses what the writer writes into the original storage, on the calling thread. Unlike {@link #save} it
     * compresses everything, {@link #setSkipIncompressible incompressible} or not.
     *
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws UnsupportedOperationException if the original storage can't save from a writer
     */
    @Override
    public SaveResult write(Long id, ContentWriter writer) throws StorageException {
        Objects.requireNonNull(id, "id");
        return locks.withLock(id, () -> {
            HashingOutputStream[] uncompressed = new HashingOutputStream[1];
            try {
                if (filesizeStorage != null) {
                    filesizeStorage.delete(id);
                }
                originalStorage.write(id, out -> {
                    LevelGzipOutputStream gzip = new LevelGzipOutputStream(out, bufferSize, compressionLevel);
                    try {
                        uncompressed[0] = new HashingOutputStream(gzip);
                        writer.writeTo(uncompressed[0]);
                        gzip.finishWithSize();
                    } finally {
                        gzip.end();
                    }
                });
            } catch (StorageException e) {
                throw new StorageException("Can't save file", e, id);
            }
            SaveResult result = uncompressed[0].result();
            keepSizeUnlessInFile(id, result.getBytesSaved());
            return result;
        });
    }

    /**
     * A JDK gzip stream with the compression level of the storage.
     */
    private static final class LevelGzipOutputStream extends GZIPOutputStream {

        LevelGzipOutputStream(OutputStream out, int bufferSize, int level) throws IOException {
            super(out, bufferSize);
            def.setLevel(level);
        }

        /**
         * Ends the gzip, with its whole size after a lot of data, as {@link GzipCompressingInputStream} does.
         */
        void finishWithSize() throws IOException {
            finish();
            if (GzipSize.needsMember(def.getBytesWritten())) {
                out.write(GzipSize.member(def.getBytesRead()));
            }
        }

        /**
         * Frees the native memory of the deflater without closing the stream under it.
         */
        void end() {
            def.end();
        }
    }

    @Override
    public void forEachId(IdAction action) throws StorageException {
        originalStorage.forEachId(action);
    }

    /**
     * {@inheritDoc}
     * <p>
     * Compresses the stream into a file staged in the original storage. The commit replaces the file and keeps its
     * size as one step for the id, like {@link #save}.
     *
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws UnsupportedOperationException if the original storage can't stage a file
     */
    @Override
    public StagedSave stage(Long id, InputStream in) throws StorageException {
        InputStream opened = in;
        StagedSave original;
        DigestInputStream hashed;
        GzipCompressingInputStream gzip;
        try {
            Objects.requireNonNull(id, "id");
            hashed = Sha256.digesting(in);
            gzip = compressing(hashed);
            opened = gzip;
            original = originalStorage.stage(id, gzip);
        } catch (StorageException e) {
            closeQuietly(opened, e);
            throw new StorageException("Can't save file", e, id);
        } catch (RuntimeException e) {
            closeQuietly(opened, e);
            throw e;
        }
        SaveResult result = new SaveResult(gzip.getBytesRead(), Sha256.hex(hashed.getMessageDigest()));
        return new StagedSave() {
            @Override
            public SaveResult getResult() {
                return result;
            }

            @Override
            public void commit() throws StorageException {
                locks.withLock(id, () -> {
                    if (filesizeStorage != null) {
                        filesizeStorage.delete(id);
                    }
                    original.commit();
                    keepSizeUnlessInFile(id, result.getBytesSaved());
                    return null;
                });
            }

            @Override
            public void discard() {
                original.discard();
            }
        };
    }

    @Override
    public void read(Long id, OutputStream out) throws StorageException {
        try (InputStream in = readAsStream(id)) {
            byte[] buffer = new byte[bufferSize];
            for (int n; (n = in.read(buffer)) != -1; ) {
                out.write(buffer, 0, n);
            }
        } catch (IOException e) {
            throw new StorageException("Can't read file", e, id);
        }
    }

    @Override
    public InputStream readAsStream(Long id) throws StorageException {
        InputStream stored = originalStorage.readAsStream(id);
        try {
            return new GZIPInputStream(stored, bufferSize);
        } catch (IOException | RuntimeException e) {
            closeQuietly(stored, e);
            throw new StorageException("Can't read file", e, id);
        }
    }

    @Override
    public void delete(Long id) throws StorageException {
        Objects.requireNonNull(id, "id");
        locks.withLock(id, () -> {
            originalStorage.delete(id);
            if (filesizeStorage != null) {
                filesizeStorage.delete(id);
            }
            return null;
        });
    }

    /**
     * {@inheritDoc}
     * <p>
     * Reads it from the end of the stored file, without checking the file: a damaged one fails when it is read. A file
     * that doesn't have its size there is decompressed, see {@link #setFilesizeStorage}.
     * <p>
     * The end is right for every file saved through this class or converted by
     * {@link com.nanolaba.filestorage.util.PlainToGzipConverter}, whatever its content. A gzip of several members that
     * another tool put into the original storage ends with the size of its last member, which is noticed only when it
     * is far too small for the file: don't rely on this method for files the application doesn't write itself.
     *
     * @throws NullPointerException if {@code id} is {@code null}
     */
    @Override
    public long size(Long id) throws StorageException {
        try {
            return sizeOfExisting(id);
        } catch (StorageFileNotFoundException e) {
            // Deleted while its size was found.
            return 0L;
        }
    }

    private long sizeOfExisting(Long id) throws StorageException {
        Long inFile = sizeInFile(id);
        if (inFile != null) {
            return inFile;
        }
        if (!originalStorage.isExists(id)) {
            return 0L;
        }
        if (filesizeStorage == null) {
            return decompressedSize(id);
        }
        Long kept = keptSize(id);
        if (kept != null) {
            return kept;
        }
        // Under the lock of the id: a save running meanwhile could otherwise get its size replaced by the size of
        // the version it replaced.
        return locks.withLock(id, () -> {
            if (!originalStorage.isExists(id)) {
                return 0L;
            }
            Long keptMeanwhile = keptSize(id);
            if (keptMeanwhile != null) {
                return keptMeanwhile;
            }
            long size = decompressedSize(id);
            keepSize(id, size);
            return size;
        });
    }

    /**
     * The size from the end of the stored file, or {@code null} if it doesn't tell it or can't be read alone.
     */
    private Long sizeInFile(Long id) throws StorageException {
        try {
            return GzipSize.of(originalStorage.readTail(id, GzipSize.TAIL_LENGTH));
        } catch (UnsupportedOperationException e) {
            return null;
        }
    }

    /**
     * After a save, keeps the size in the filesize storage, if there is one and {@link #size} needs it.
     */
    private void keepSizeUnlessInFile(Long id, long size) throws StorageException {
        if (filesizeStorage == null) {
            return;
        }
        try {
            if (sizeInFile(id) != null) {
                return;
            }
        } catch (StorageException e) {
            LOG.debug(e, "Can't read the end of the saved file {}, its size is kept in the filesize storage", id);
        }
        keepSize(id, size);
    }

    /**
     * The size from the filesize storage, or {@code null} if it has none or a damaged one.
     */
    private Long keptSize(Long id) throws StorageException {
        if (!filesizeStorage.isExists(id)) {
            return null;
        }
        try (InputStream in = filesizeStorage.readAsStream(id)) {
            return Long.parseLong(new String(in.readAllBytes(), StandardCharsets.US_ASCII).trim());
        } catch (StorageFileNotFoundException e) {
            // Deleted by a save running meanwhile, which keeps the new size under the lock.
            return null;
        } catch (StorageFileDamagedException e) {
            LOG.warn("The size kept for the file {} is damaged: it is found from the file again", id);
            return null;
        } catch (NumberFormatException e) {
            return null;
        } catch (IOException e) {
            throw new StorageException("Can't read filesize", e, id);
        }
    }

    /**
     * A size that can't be saved is deleted: without it {@link #size} finds the size from the file, with a stale
     * one it would return a wrong size.
     */
    private void keepSize(Long id, long size) throws StorageException {
        try {
            filesizeStorage.save(id, new ByteArrayInputStream(String.valueOf(size).getBytes(StandardCharsets.US_ASCII)));
        } catch (UnsupportedOperationException e) {
            // A read-only filesize storage: the size is not kept and there is nothing to delete.
            LOG.debug("The filesize storage is read-only, the size of {} is not kept", id);
        } catch (StorageException | RuntimeException e) {
            try {
                filesizeStorage.delete(id);
            } catch (StorageException | RuntimeException deleteFailure) {
                e.addSuppressed(deleteFailure);
                throw new StorageException("Can't save filesize", e, id);
            }
        }
    }

    private long decompressedSize(Long id) throws StorageException {
        try (InputStream in = readAsStream(id)) {
            long size = 0L;
            byte[] buffer = new byte[bufferSize];
            for (int n; (n = in.read(buffer)) != -1; ) {
                size += n;
            }
            return size;
        } catch (IOException e) {
            throw new StorageException("Can't read size", e, id);
        }
    }

    @Override
    public boolean isExists(Long id) throws StorageException {
        return originalStorage.isExists(id);
    }

    @Override
    public IStorageInfo getStorageInfo() throws StorageException {
        return originalStorage.getStorageInfo();
    }

    private static void closeQuietly(InputStream in, Exception failure) {
        try {
            in.close();
        } catch (IOException | RuntimeException e) {
            failure.addSuppressed(e);
        }
    }
}
