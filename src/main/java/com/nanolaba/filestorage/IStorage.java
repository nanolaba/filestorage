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
 *     a storage that can tell that a file is damaged throws {@link StorageFileDamagedException}, and other failures
 *     throw a plain {@link StorageException}.</li>
 *     <li>{@link #delete} of a missing file does nothing; {@link #size} of a missing file is {@code 0}.</li>
 *     <li>The methods may be called from several threads at once.</li>
 * </ul>
 */
public interface IStorage {

    /**
     * Recounts the statistics returned by {@link #getStorageInfo()} from the stored files. It may run while the
     * storage is in use: what it can count wrong is limited to the changes made during the recount, and the next
     * one corrects it.
     *
     * @throws StorageException if the files can't be counted or the statistics can't be written
     */
    void rebuild() throws StorageException;

    /**
     * Saves the stream as the file with this id, replacing the previous version.
     *
     * @param id the id of the file, not {@code null}
     * @param in the content; closed when the method returns, whether it succeeds or not
     * @return the number of bytes read from the stream and their SHA-256
     * @throws StorageException if the stream can't be read or the file can't be written; the previous version stays
     * @throws NullPointerException if {@code id} is {@code null}
     */
    SaveResult save(Long id, InputStream in) throws StorageException;

    /**
     * Writes the stream as a new version of the file with this id without showing it: until
     * {@link StagedSave#commit()} the storage gives the previous version. Closes the input like {@link #save}; if it
     * fails, nothing is staged. A staged file that is neither committed nor discarded, say in a process that dies,
     * is garbage the storage may clean up later.
     * <p>
     * The storages of this library implement it; for others it throws {@link UnsupportedOperationException}.
     *
     * @param id the id of the file, not {@code null}
     * @param in the content; closed when the method returns, whether it succeeds or not
     * @return the staged file, to {@link StagedSave#commit() commit} or {@link StagedSave#discard() discard}
     * @throws StorageException if the stream can't be read or the file can't be written; nothing is staged then
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws UnsupportedOperationException if the storage can't stage a file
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
     * @param id     the id of the file, not {@code null}
     * @param writer writes the content to the stream it is given
     * @return the number of bytes the writer wrote and their hash
     * @throws StorageException if the writer throws an {@link IOException} or the file can't be written; the
     *                          previous version stays. An unchecked exception of the writer is thrown as it is.
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws UnsupportedOperationException if the storage can't save from a writer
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
     *
     * @param action called with the id of each stored file
     * @throws StorageException if the files can't be listed, or the one the action threw
     * @throws UnsupportedOperationException if the storage can't list its files
     */
    default void forEachId(IdAction action) throws StorageException {
        throw new UnsupportedOperationException(getClass().getName() + " can't list its files");
    }

    /**
     * Writes the content of a file for {@link #write}.
     */
    @FunctionalInterface
    interface ContentWriter {

        /**
         * Writes the content to the stream, which it may close.
         *
         * @param out the stream of the new version of the file
         * @throws IOException if the content can't be written: the save fails and the previous version stays
         */
        void writeTo(OutputStream out) throws IOException;
    }

    /**
     * What {@link #forEachId} does with each id.
     */
    @FunctionalInterface
    interface IdAction {

        /**
         * Handles the id of one stored file.
         *
         * @param id the id of the file
         * @throws StorageException to stop the walk: {@link #forEachId} throws it as it is
         */
        void accept(Long id) throws StorageException;
    }

    /**
     * Writes the file to the stream; the stream is left open.
     *
     * @param id  the id of the file, not {@code null}
     * @param out where the content of the file goes
     * @throws StorageFileNotFoundException if there is no file with this id
     * @throws StorageException if the file can't be read or the stream can't be written
     * @throws NullPointerException if {@code id} is {@code null}
     */
    void read(Long id, OutputStream out) throws StorageException;

    /**
     * Opens the file for reading; the caller closes the stream.
     *
     * @param id the id of the file, not {@code null}
     * @return the content of the file, as it was saved
     * @throws StorageFileNotFoundException if there is no file with this id
     * @throws StorageException if the file can't be opened
     * @throws NullPointerException if {@code id} is {@code null}
     */
    InputStream readAsStream(Long id) throws StorageException;

    /**
     * Deletes the file with this id; does nothing if there is none.
     *
     * @param id the id of the file, not {@code null}
     * @throws StorageException if the file can't be deleted
     * @throws NullPointerException if {@code id} is {@code null}
     */
    void delete(Long id) throws StorageException;

    /**
     * The size of the file as it was saved, or {@code 0} if there is no such file.
     *
     * @param id the id of the file, not {@code null}
     * @return the number of bytes of the file as it was saved, or {@code 0}
     * @throws StorageException if the size can't be found
     * @throws NullPointerException if {@code id} is {@code null}
     */
    long size(Long id) throws StorageException;

    /**
     * Reads the end of the file and its size, both of the same version, without reading what comes before: for a
     * format that keeps something at the end of a file, as a gzip keeps the size of its content.
     * <p>
     * The storages of this library that keep the files as they are given implement it; for others, a
     * {@link com.nanolaba.filestorage.gzip.GzipProxyStorage} among them, it throws
     * {@link UnsupportedOperationException}.
     *
     * @param id       the id of the file, not {@code null}
     * @param maxBytes how many bytes of the end to read; a shorter file is read whole
     * @return the end of the file and the size of the whole file
     * @throws StorageFileNotFoundException if there is no file with this id
     * @throws StorageException if the file can't be read
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws IllegalArgumentException if {@code maxBytes} is negative
     * @throws UnsupportedOperationException if the storage can't read the end of a file alone
     */
    default FileTail readTail(Long id, int maxBytes) throws StorageException {
        throw new UnsupportedOperationException(getClass().getName() + " can't read the end of a file");
    }

    /**
     * Whether the storage holds a file with this id. Another thread may save or delete it right after the answer, so
     * to read a file, read it and catch {@link StorageFileNotFoundException} instead.
     *
     * @param id the id of the file, not {@code null}
     * @return {@code true} if the file is stored
     * @throws StorageException if the storage can't tell
     * @throws NullPointerException if {@code id} is {@code null}
     */
    boolean isExists(Long id) throws StorageException;

    /**
     * The statistics of the storage: how many files it holds, how big they are, and how that changed day by day.
     *
     * @return the statistics of the storage
     * @throws StorageException if the statistics can't be read
     */
    IStorageInfo getStorageInfo() throws StorageException;
}
