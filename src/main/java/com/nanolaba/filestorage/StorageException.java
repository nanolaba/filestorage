package com.nanolaba.filestorage;

/**
 * A failure of a storage: a file can't be read, written or deleted, or the storage can't be opened or counted.
 * {@link StorageFileNotFoundException}, a subclass, means there is no file with the id. {@link #getFileId()} names the
 * file the failure is about, if it is about one.
 */
public class StorageException extends Exception {

    /** The id of the file the failure is about, or {@code null}. */
    private final Long fileId;

    /**
     * A failure without a message, a cause or a file.
     */
    public StorageException() {
        fileId = null;
    }

    /**
     * A failure with a message.
     *
     * @param message what failed
     * @param fileId  the id of the file the failure is about, or {@code null} if it is not about one
     */
    public StorageException(String message, Long fileId) {
        super(message);
        this.fileId = fileId;
    }

    /**
     * A failure with a message and its cause.
     *
     * @param message what failed
     * @param cause   the exception that caused it
     * @param fileId  the id of the file the failure is about, or {@code null} if it is not about one
     */
    public StorageException(String message, Throwable cause, Long fileId) {
        super(message, cause);
        this.fileId = fileId;
    }

    /**
     * A failure with its cause, whose message it takes.
     *
     * @param cause  the exception that caused it
     * @param fileId the id of the file the failure is about, or {@code null} if it is not about one
     */
    public StorageException(Throwable cause, Long fileId) {
        super(cause);
        this.fileId = fileId;
    }

    /**
     * The id of the file the failure is about.
     *
     * @return the id, or {@code null} if the failure is not about one file, as a failure of {@code init()}
     */
    public Long getFileId() {
        return fileId;
    }
}
