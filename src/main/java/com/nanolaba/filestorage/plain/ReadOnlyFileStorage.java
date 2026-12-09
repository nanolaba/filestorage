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

    /**
     * A read-only storage with the defaults: set the {@link #setRootDirectory root directory} and the layout of the
     * storage that wrote it, then call {@link #init()}.
     */
    public ReadOnlyFileStorage() {
    }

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

    /**
     * Refuses to save: closes the input and throws {@link UnsupportedOperationException}.
     *
     * @param id the id of the file, not {@code null}
     * @param in closed unread
     * @return never returns normally
     * @throws StorageException never: the save is refused
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws UnsupportedOperationException always otherwise
     */
    @Override
    public SaveResult save(Long id, InputStream in) throws StorageException {
        closeQuietly(in);
        Objects.requireNonNull(id, "id");
        throw refusal();
    }

    /**
     * Refuses to stage: closes the input and throws {@link UnsupportedOperationException}.
     *
     * @param id the id of the file, not {@code null}
     * @param in closed unread
     * @return never returns normally
     * @throws StorageException never: the save is refused
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws UnsupportedOperationException always otherwise
     */
    @Override
    public StagedSave stage(Long id, InputStream in) throws StorageException {
        closeQuietly(in);
        Objects.requireNonNull(id, "id");
        throw refusal();
    }

    /**
     * Refuses to save: throws {@link UnsupportedOperationException} without calling the writer.
     *
     * @param id     the id of the file, not {@code null}
     * @param writer not called
     * @return never returns normally
     * @throws StorageException never: the save is refused
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws UnsupportedOperationException always otherwise
     */
    @Override
    public SaveResult write(Long id, ContentWriter writer) throws StorageException {
        Objects.requireNonNull(id, "id");
        throw refusal();
    }

    /**
     * Refuses to delete: throws {@link UnsupportedOperationException}, even for a missing file.
     *
     * @param id the id of the file, not {@code null}
     * @throws StorageException never: the delete is refused
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws UnsupportedOperationException always otherwise
     */
    @Override
    public void delete(Long id) throws StorageException {
        Objects.requireNonNull(id, "id");
        throw refusal();
    }

    /**
     * Refuses to walk the tree, which would write the statistics: throws {@link UnsupportedOperationException}.
     *
     * @throws StorageException never: the walk is refused
     * @throws UnsupportedOperationException always
     */
    @Override
    public void rebuild() throws StorageException {
        throw refusal();
    }

    /**
     * Statistics can't be tracked without writing them, so {@code true} is refused.
     *
     * @param trackStatistics {@code false}, the only value accepted
     * @throws UnsupportedOperationException if it is {@code true}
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
