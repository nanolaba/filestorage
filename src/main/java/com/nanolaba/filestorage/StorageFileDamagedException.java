package com.nanolaba.filestorage;

/**
 * The storage has a file with this id, but what it keeps is not what was saved: reading it again won't help, saving it
 * again will. Failures that may pass, such as an I/O error, are a plain {@link StorageException}.
 */
public class StorageFileDamagedException extends StorageException {

    private static final long serialVersionUID = 1L;

    /**
     * A failure for the damaged file with this id.
     *
     * @param fileId the id of the damaged file
     */
    public StorageFileDamagedException(Long fileId) {
        super("The file for id '" + fileId + "' is damaged", fileId);
    }

    /**
     * A failure for the damaged file with this id.
     *
     * @param fileId the id of the damaged file
     * @param cause  what is wrong with it
     */
    public StorageFileDamagedException(Long fileId, Throwable cause) {
        super("The file for id '" + fileId + "' is damaged", cause, fileId);
    }
}
