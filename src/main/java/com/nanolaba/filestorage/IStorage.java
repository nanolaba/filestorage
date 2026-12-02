package com.nanolaba.filestorage;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;

/**
 * A store of files ("blobs") identified by a {@code Long} id.
 * <p>
 * The contract every implementation keeps:
 * <ul>
 *     <li>The id must not be {@code null}: a {@code null} id throws {@link NullPointerException}.</li>
 *     <li>{@link #save} replaces the file with the same id and closes the input stream, whether it succeeds or not.
 *     If it fails, the previous version of the file stays as it was.</li>
 *     <li>{@link #read} and {@link #readAsStream} of a missing file throw {@link StorageFileNotFoundException};
 *     other failures throw a plain {@link StorageException}.</li>
 *     <li>{@link #delete} of a missing file does nothing; {@link #size} of a missing file is {@code 0}.</li>
 *     <li>The methods may be called from several threads at once.</li>
 * </ul>
 */
public interface IStorage {

    /**
     * Recounts the statistics returned by {@link #getStorageInfo()} from the stored files. It may run while the
     * storage is in use: what it can count wrong is limited to the changes made during the recount, and the next
     * one corrects it.
     */
    void rebuild() throws StorageException;

    /**
     * Saves the stream as the file with this id, replacing the previous version.
     *
     * @return the number of bytes read from the stream
     */
    SaveResult save(Long id, InputStream in) throws StorageException;

    /**
     * Writes the stream as a new version of the file with this id without showing it: until
     * {@link StagedSave#commit()} the storage gives the previous version. Closes the input like {@link #save}; if it
     * fails, nothing is staged. A staged file that is neither committed nor discarded, say in a process that dies,
     * is garbage the storage may clean up later.
     * <p>
     * The storages of this library implement it; for others it throws {@link UnsupportedOperationException}.
     */
    default StagedSave stage(Long id, InputStream in) throws StorageException {
        try {
            in.close();
        } catch (IOException ignored) {
            // Unsupported anyway.
        }
        throw new UnsupportedOperationException(getClass().getName() + " can't stage a file");
    }

    /**
     * Saves what the writer writes as the file with this id, replacing the previous version: for content that is
     * produced rather than read, such as a generated document or an archive, without holding it in memory or
     * running a second thread for a pipe. The writer may close the stream it is given. If the writer or the storage
     * fails, the previous version stays.
     * <p>
     * The storages of this library implement it; for others it throws {@link UnsupportedOperationException}.
     *
     * @return the number of bytes the writer wrote and their hash
     */
    default SaveResult write(Long id, ContentWriter writer) throws StorageException {
        throw new UnsupportedOperationException(getClass().getName() + " can't save from a writer");
    }

    /**
     * Calls the action with the id of every stored file, in no particular order: to find the files a database no
     * longer refers to, or to check every file. A file saved or deleted meanwhile may or may not be visited; a
     * staged file is not, until it is committed. A failure of the action stops the walk and is thrown as it is.
     * <p>
     * The storages of this library implement it; for others it throws {@link UnsupportedOperationException}.
     */
    default void forEachId(IdAction action) throws StorageException {
        throw new UnsupportedOperationException(getClass().getName() + " can't list its files");
    }

    /**
     * Writes the content of a file for {@link #write}.
     */
    @FunctionalInterface
    interface ContentWriter {
        void writeTo(OutputStream out) throws IOException;
    }

    /**
     * What {@link #forEachId} does with each id.
     */
    @FunctionalInterface
    interface IdAction {
        void accept(Long id) throws StorageException;
    }

    /**
     * Writes the file to the stream; the stream is left open.
     */
    void read(Long id, OutputStream out) throws StorageException;

    /**
     * Opens the file for reading; the caller closes the stream.
     */
    InputStream readAsStream(Long id) throws StorageException;

    void delete(Long id) throws StorageException;

    /**
     * The size of the file as it was saved, or {@code 0} if there is no such file.
     */
    long size(Long id) throws StorageException;

    boolean isExists(Long id) throws StorageException;

    IStorageInfo getStorageInfo() throws StorageException;
}
