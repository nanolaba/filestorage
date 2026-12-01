package com.nanolaba.filestorage;

/**
 * The storage has no file with this id. Other failures of reading, such as an I/O error, are a plain
 * {@link StorageException}, so a caller can tell "no such file" (a 404) from "the storage failed" (a 500) without
 * asking {@link IStorage#isExists} first, which another thread may make stale.
 */
public class StorageFileNotFoundException extends StorageException {

    private static final long serialVersionUID = 1L;

    public StorageFileNotFoundException(Long fileId) {
        super("The file for id '" + fileId + "' does not exist", fileId);
    }
}
