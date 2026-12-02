package com.nanolaba.filestorage.gzip;

import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.IStorageInfo;
import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileNotFoundException;
import com.nanolaba.filestorage.util.HashingOutputStream;
import com.nanolaba.filestorage.util.IdLocks;
import com.nanolaba.filestorage.util.Sha256;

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
 * {@link #size} is the size of the uncompressed file. Finding it means decompressing the whole file, so it can be
 * kept in the optional {@link #setFilesizeStorage filesize storage}: one small file per id with the size as decimal
 * text. {@link #getStorageInfo()} is the one of the original storage, so its total size is the compressed one.
 */
public class GzipProxyStorage implements IStorage {

    private static final System.Logger LOG = System.getLogger(GzipProxyStorage.class.getName());

    /**
     * Saving a file and keeping its size are one step for an id, so a kept size is always the size of the stored
     * version.
     */
    private final IdLocks locks = new IdLocks();

    private int bufferSize = 64 * 1024;
    private int compressionLevel = Deflater.DEFAULT_COMPRESSION;
    private boolean skipIncompressible = true;
    private IStorage originalStorage;
    private IStorage filesizeStorage;

    public IStorage getOriginalStorage() {
        return originalStorage;
    }

    public void setOriginalStorage(IStorage originalStorage) {
        this.originalStorage = originalStorage;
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

    public int getCompressionLevel() {
        return compressionLevel;
    }

    /**
     * From {@link Deflater#BEST_SPEED} (1) to {@link Deflater#BEST_COMPRESSION} (9); the default is
     * {@link Deflater#DEFAULT_COMPRESSION}, which is 6. Level 9 compresses text about 3 times slower than level 6
     * for files 5% smaller. Files saved with any level are read the same way.
     */
    public void setCompressionLevel(int compressionLevel) {
        if (compressionLevel < Deflater.DEFAULT_COMPRESSION || compressionLevel > Deflater.BEST_COMPRESSION) {
            throw new IllegalArgumentException("The compression level must be from -1 to 9: " + compressionLevel);
        }
        this.compressionLevel = compressionLevel;
    }

    public boolean isSkipIncompressible() {
        return skipIncompressible;
    }

    /**
     * Whether a file whose first {@link #setBufferSize buffer} does not compress, such as a JPEG, a ZIP or an
     * office document, is stored without compressing, which saves the CPU for no loss of space. On by default.
     * The stored file is a standard gzip either way, read by every version.
     */
    public void setSkipIncompressible(boolean skipIncompressible) {
        this.skipIncompressible = skipIncompressible;
    }

    private GzipCompressingInputStream compressing(InputStream in) {
        return new GzipCompressingInputStream(in, compressionLevel, bufferSize, skipIncompressible);
    }

    public IStorage getFilesizeStorage() {
        return filesizeStorage;
    }

    public void setFilesizeStorage(IStorage filesizeStorage) {
        this.filesizeStorage = filesizeStorage;
    }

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
     * Compresses the stream into the original storage as it is read, on the calling thread.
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
                if (filesizeStorage != null) {
                    keepSize(id, gzip.getBytesRead());
                }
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
     * Compresses what the writer writes into the original storage, on the calling thread. Unlike {@link #save} it
     * compresses everything, {@link #setSkipIncompressible incompressible} or not.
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
                        gzip.finish();
                    } finally {
                        gzip.end();
                    }
                });
            } catch (StorageException e) {
                throw new StorageException("Can't save file", e, id);
            }
            SaveResult result = uncompressed[0].result();
            if (filesizeStorage != null) {
                keepSize(id, result.getBytesSaved());
            }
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
     * Compresses the stream into a file staged in the original storage. The commit replaces the file and keeps its
     * size as one step for the id, like {@link #save}.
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
                    if (filesizeStorage != null) {
                        keepSize(id, result.getBytesSaved());
                    }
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
            LOG.log(System.Logger.Level.DEBUG, "The filesize storage is read-only, the size of " + id + " is not kept");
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
