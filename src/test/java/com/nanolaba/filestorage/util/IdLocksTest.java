package com.nanolaba.filestorage.util;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(30)
class IdLocksTest {

    private final IdLocks locks = new IdLocks();

    @Test
    void aLockExistsOnlyWhileItIsUsed() throws Exception {
        assertEquals(0, locks.size());

        String result = locks.withLock(1L, () -> {
            assertEquals(1, locks.size());
            locks.withLock(1L, () -> {
                assertEquals(1, locks.size(), "the same id, again by the same thread");
                return null;
            });
            locks.withLock(2L, () -> {
                assertEquals(2, locks.size());
                return null;
            });
            assertEquals(1, locks.size());
            return "result";
        });

        assertEquals("result", result);
        assertEquals(0, locks.size());
    }

    @Test
    void aFailedActionReleasesTheLock() throws Exception {
        IOException failure = new IOException("failed");

        assertSame(failure, assertThrows(IOException.class, () -> locks.withLock(1L, () -> {
            throw failure;
        })));

        assertEquals(0, locks.size());
        assertTrue(inAnotherThread(1L).await(10, TimeUnit.SECONDS));
    }

    @Test
    void anotherThreadWaitsForTheLockOfTheSameId() throws Exception {
        AtomicBoolean otherEntered = new AtomicBoolean();
        AtomicInteger locksSeenByOther = new AtomicInteger(-1);
        IdLocks.Action<Object, RuntimeException> enter = () -> {
            otherEntered.set(true);
            locksSeenByOther.set(locks.size());
            return null;
        };
        Thread other = new Thread(() -> locks.withLock(1L, enter));
        other.setDaemon(true);

        locks.withLock(1L, () -> {
            other.start();
            // Until it parks on the lock, or gets in.
            while (!otherEntered.get() && other.getState() != Thread.State.WAITING) {
                Thread.onSpinWait();
            }
            assertFalse(otherEntered.get(), "entered while the lock was held");
            return null;
        });

        other.join(TimeUnit.SECONDS.toMillis(10));
        assertTrue(otherEntered.get(), "entered once the lock was released");
        assertEquals(1, locksSeenByOther.get(), "the lock stays while the other thread holds it");
        assertEquals(0, locks.size());
    }

    @Test
    void differentIdsDoNotWaitForEachOther() throws Exception {
        locks.withLock(1L, () -> {
            assertTrue(inAnotherThread(2L).await(10, TimeUnit.SECONDS));
            return null;
        });
    }

    /**
     * Takes the lock of the id in another thread; the latch opens once it has.
     */
    private CountDownLatch inAnotherThread(Long id) {
        CountDownLatch done = new CountDownLatch(1);
        Thread thread = new Thread(() -> locks.withLock(id, () -> {
            done.countDown();
            return null;
        }));
        thread.setDaemon(true);
        thread.start();
        return done;
    }
}
