package com.nanolaba.filestorage.plain;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

final class AtomicMove {

    private static final int ATTEMPTS = 200;

    private static final long PAUSE_MILLIS = 10;

    /**
     * The rename of one attempt: the file system's, or in the tests one that refuses as Windows does, so that the
     * retries are tested on every system.
     */
    interface Rename {
        void rename(Path source, Path target) throws IOException;
    }

    private static final Rename ATOMIC = (source, target) ->
            Files.move(source, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);

    private AtomicMove() {
    }

    /**
     * Renames the file over the target in one step. Windows refuses the rename while another thread replaces the
     * same target or holds it open without sharing: the rename is tried again for about two seconds then.
     */
    static void replace(Path source, Path target) throws IOException {
        replace(source, target, ATOMIC, PAUSE_MILLIS);
    }

    /**
     * {@link #replace(Path, Path)} with the rename of each attempt and the pause after a refused one given.
     */
    static void replace(Path source, Path target, Rename rename, long pauseMillis) throws IOException {
        for (int attempt = 1; ; attempt++) {
            try {
                rename.rename(source, target);
                return;
            } catch (AccessDeniedException e) {
                if (attempt >= ATTEMPTS) {
                    throw e;
                }
                pause(e, pauseMillis);
            }
        }
    }

    private static void pause(IOException cause, long millis) throws InterruptedIOException {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            InterruptedIOException interrupted = new InterruptedIOException("Interrupted while renaming a file");
            interrupted.addSuppressed(cause);
            throw interrupted;
        }
    }
}
