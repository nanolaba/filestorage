package com.nanolaba.filestorage.encrypted;

import java.io.IOException;

/**
 * The stored bytes are not the ones that were saved, as opposed to a failure to read them.
 */
final class DamagedChunkException extends IOException {

    private static final long serialVersionUID = 1L;

    DamagedChunkException(String message) {
        super(message);
    }

    DamagedChunkException(String message, Throwable cause) {
        super(message, cause);
    }
}
