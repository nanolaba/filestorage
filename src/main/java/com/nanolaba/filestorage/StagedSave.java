package com.nanolaba.filestorage;

/**
 * A new version of a file written by {@link IStorage#stage} and not shown yet: until {@link #commit()} the storage
 * gives the previous version, or no file. {@link #discard()} throws it away.
 * <p>
 * It lets a file follow a database transaction: stage it inside the transaction, commit it after the transaction
 * commits, discard it after a rollback. Closing it discards it unless it is committed, so try-with-resources leaves
 * nothing behind when the code between fails. One thread uses it at a time.
 */
public interface StagedSave extends AutoCloseable {

    /**
     * What was read from the input: known once the file is staged.
     *
     * @return the number of bytes read from the input and their SHA-256
     */
    SaveResult getResult();

    /**
     * Makes the staged file the current version of its id, replacing the previous one, as {@link IStorage#save}
     * would. If it fails, the previous version stays and the staged file can still be discarded.
     *
     * @throws StorageException if the staged file can't replace the previous version
     * @throws IllegalStateException if it is committed or discarded already
     */
    void commit() throws StorageException;

    /**
     * Throws the staged file away; the previous version stays. Does nothing once it is committed or discarded.
     */
    void discard();

    /**
     * {@link #discard() Discards} the staged file unless it is committed.
     */
    @Override
    default void close() {
        discard();
    }
}
