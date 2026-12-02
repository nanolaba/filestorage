package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Paths;
import java.util.Objects;

/**
 * A {@link FileStorage} of a root that this process only reads, such as a backup copy or the files of another
 * application. Opening it changes nothing on the disk and starts no thread: {@link #init()} refuses a missing root
 * instead of creating it, checks the layout against {@code storage.properties} or the files without writing the file,
 * and {@link #getStorageInfo()} only reads the statistics other instances wrote. Every method that would change a
 * file throws {@link UnsupportedOperationException}, or {@link NullPointerException} for a {@code null} id, as every
 * storage does.
 * <p>
 * Configure it as a {@link FileStorage}, with the same extension and subdirectory length as the storage that wrote
 * the root. It is also what a {@link com.nanolaba.filestorage.gzip.GzipProxyStorage} wants as its filesize storage over
 * a read-only root: it then finds sizes by decompressing and does not keep them.
 */
public class ReadOnlyFileStorage extends FileStorage {

    @Override
    boolean readOnly() {
        return true;
    }

    private UnsupportedOperationException refusal() {
        String root = getRootDirectory();
        return new UnsupportedOperationException(root == null ? "The storage is read-only"
                : "The storage in " + Paths.get(root).toAbsolutePath() + " is read-only");
    }

    private static void closeQuietly(InputStream in) {
        if (in != null) {
            try {
                in.close();
            } catch (IOException ignored) {
                // The change is refused anyway.
            }
        }
    }

    @Override
    public SaveResult save(Long id, InputStream in) throws StorageException {
        closeQuietly(in);
        Objects.requireNonNull(id, "id");
        throw refusal();
    }

    @Override
    public StagedSave stage(Long id, InputStream in) throws StorageException {
        closeQuietly(in);
        Objects.requireNonNull(id, "id");
        throw refusal();
    }

    @Override
    public SaveResult write(Long id, ContentWriter writer) throws StorageException {
        Objects.requireNonNull(id, "id");
        throw refusal();
    }

    @Override
    public void delete(Long id) throws StorageException {
        Objects.requireNonNull(id, "id");
        throw refusal();
    }

    @Override
    public void rebuild() throws StorageException {
        throw refusal();
    }

    /**
     * Statistics can't be tracked without writing them, so {@code true} is refused.
     */
    @Override
    public void setTrackStatistics(boolean trackStatistics) {
        if (trackStatistics) {
            throw new UnsupportedOperationException("A read-only storage can't track statistics");
        }
        super.setTrackStatistics(false);
    }

    /**
     * Does nothing: a read-only storage holds no thread.
     */
    @Override
    public void close() {
    }
}
