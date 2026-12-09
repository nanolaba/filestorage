package com.nanolaba.filestorage.plain;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The rename over the previous version. Windows refuses it while another thread replaces the same file; here a rename
 * refuses at will, so the retries are checked on every system.
 */
class AtomicMoveTest {

    @TempDir
    Path tempDir;

    /**
     * A rename that is refused as many times as the test says, records every attempt and never loops for ever.
     */
    private static final class RefusingRename implements AtomicMove.Rename {

        private final int refusals;
        final List<AccessDeniedException> thrown = new ArrayList<>();
        int attempts;

        RefusingRename(int refusals) {
            this.refusals = refusals;
        }

        @Override
        public void rename(Path source, Path target) throws IOException {
            attempts++;
            if (attempts > 1000) {
                throw new AssertionError("the rename is tried again and again");
            }
            if (attempts <= refusals) {
                AccessDeniedException refused = new AccessDeniedException(source.toString());
                thrown.add(refused);
                throw refused;
            }
        }
    }

    @Test
    void theFileReplacesTheTarget() throws Exception {
        Path source = Files.writeString(tempDir.resolve("source"), "new");
        Path target = Files.writeString(tempDir.resolve("target"), "old");

        AtomicMove.replace(source, target);

        assertEquals("new", Files.readString(target));
        assertFalse(Files.exists(source));
    }

    @Test
    void aRefusedRenameIsTriedAgain() throws Exception {
        RefusingRename rename = new RefusingRename(2);

        AtomicMove.replace(tempDir.resolve("source"), tempDir.resolve("target"), rename, 0);

        assertEquals(3, rename.attempts);
    }

    @Test
    void theRenameIsTriedTwoHundredTimes() {
        RefusingRename rename = new RefusingRename(Integer.MAX_VALUE);

        AccessDeniedException e = assertThrows(AccessDeniedException.class,
                () -> AtomicMove.replace(tempDir.resolve("source"), tempDir.resolve("target"), rename, 0));

        assertEquals(200, rename.attempts);
        assertSame(rename.thrown.get(199), e, "the last refusal");
    }

    @Test
    void theRenameSucceedsAtTheLastAttempt() throws Exception {
        RefusingRename rename = new RefusingRename(199);

        AtomicMove.replace(tempDir.resolve("source"), tempDir.resolve("target"), rename, 0);

        assertEquals(200, rename.attempts);
    }

    @Test
    void anotherFailureIsNotTriedAgain() {
        IOException failure = new IOException("disk full");
        int[] attempts = new int[1];

        IOException e = assertThrows(IOException.class, () -> AtomicMove.replace(tempDir.resolve("source"),
                tempDir.resolve("target"), (source, target) -> {
                    attempts[0]++;
                    throw failure;
                }, 0));

        assertSame(failure, e);
        assertEquals(1, attempts[0]);
    }

    /**
     * An interrupt ends the pause: the rename gives up, keeps the refusal it waited for and the interrupt.
     */
    @Test
    void anInterruptStopsTheRetries() {
        RefusingRename rename = new RefusingRename(Integer.MAX_VALUE);
        Thread.currentThread().interrupt();
        try {
            InterruptedIOException e = assertThrows(InterruptedIOException.class,
                    () -> AtomicMove.replace(tempDir.resolve("source"), tempDir.resolve("target"), rename, 10));

            assertTrue(Thread.currentThread().isInterrupted(), "the interrupt is kept");
            assertEquals(1, rename.attempts);
            assertArrayEquals(new Throwable[]{rename.thrown.get(0)}, e.getSuppressed());
        } finally {
            Thread.interrupted();
        }
    }
}
