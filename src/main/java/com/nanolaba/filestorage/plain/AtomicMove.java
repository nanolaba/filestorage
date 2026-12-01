package com.nanolaba.filestorage.plain;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

final class AtomicMove {

    private static final int ATTEMPTS = 200;

    private AtomicMove() {
    }

    /**
     * Renames the file over the target in one step. Windows refuses the rename while another thread replaces the
     * same target or holds it open without sharing: the rename is tried again for about two seconds then.
     */
    static void replace(Path source, Path target) throws IOException {
        for (int attempt = 1; ; attempt++) {
            try {
                Files.move(source, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                return;
            } catch (AccessDeniedException e) {
                if (attempt >= ATTEMPTS) {
                    throw e;
                }
                pause(e);
            }
        }
    }

    private static void pause(IOException cause) throws InterruptedIOException {
        try {
            Thread.sleep(10);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            InterruptedIOException interrupted = new InterruptedIOException("Interrupted while renaming a file");
            interrupted.addSuppressed(cause);
            throw interrupted;
        }
    }
}
