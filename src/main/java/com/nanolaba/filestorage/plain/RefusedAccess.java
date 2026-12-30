package com.nanolaba.filestorage.plain;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.file.AccessDeniedException;

/**
 * Repeats what Windows refuses for a moment, while another thread or process replaces the file or holds it open.
 */
final class RefusedAccess {

    /**
     * What may be refused.
     */
    interface Attempt<T> {
        T run() throws IOException;
    }

    private RefusedAccess() {
    }

    /**
     * Looks at a file that another process may be replacing or deleting: 20 times, 10 ms apart, since that takes a few
     * milliseconds, and a file that stays refused must not hold the reader up for long.
     */
    static <T> T look(Attempt<T> action) throws IOException {
        return retry(20, 10, action);
    }

    /**
     * Runs the attempt until it isn't refused, at most so many times and with a pause after each refusal; the last
     * refusal is thrown, and so is any other failure at once.
     */
    static <T> T retry(int attempts, long pauseMillis, Attempt<T> action) throws IOException {
        for (int attempt = 1; ; attempt++) {
            try {
                return action.run();
            } catch (AccessDeniedException e) {
                if (attempt >= attempts) {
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
            InterruptedIOException interrupted = new InterruptedIOException(
                    "Interrupted while waiting for a file that the system refused");
            interrupted.addSuppressed(cause);
            throw interrupted;
        }
    }
}
