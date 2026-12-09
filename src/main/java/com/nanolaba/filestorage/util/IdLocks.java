package com.nanolaba.filestorage.util;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * A lock for each id: operations on one id run one at a time, operations on different ids never wait for each other.
 * A lock exists only while someone holds or waits for it, so the map does not grow with the number of ids.
 * <p>
 * Used by the storages of this library; not part of its API, and may change in any release.
 */
public final class IdLocks {

    private final ConcurrentHashMap<Long, Entry> locks = new ConcurrentHashMap<>();

    /**
     * Locks with no id held.
     */
    public IdLocks() {
    }

    /**
     * What runs under the lock of an id.
     *
     * @param <T> what it returns
     * @param <E> the exception it may throw
     */
    public interface Action<T, E extends Exception> {

        /**
         * Runs the operation.
         *
         * @return its result
         * @throws E if it fails
         */
        T run() throws E;
    }

    /**
     * Runs the action holding the lock of the id, waiting while another thread holds it. A thread that holds the lock
     * of an id can take it again.
     *
     * @param <T>    what the action returns
     * @param <E>    the exception the action may throw
     * @param id     the id, not {@code null}
     * @param action what to run
     * @return what the action returns
     * @throws E the exception of the action, as it is
     */
    public <T, E extends Exception> T withLock(Long id, Action<T, E> action) throws E {
        Entry entry = locks.compute(id, (key, existing) -> {
            Entry e = existing == null ? new Entry() : existing;
            e.users++;
            return e;
        });
        entry.lock.lock();
        try {
            return action.run();
        } finally {
            entry.lock.unlock();
            locks.computeIfPresent(id, (key, e) -> --e.users == 0 ? null : e);
        }
    }

    /**
     * How many ids have a lock now; a test sees that the map does not grow.
     */
    int size() {
        return locks.size();
    }

    private static final class Entry {
        final ReentrantLock lock = new ReentrantLock();
        // Changed only inside compute() of the map, which runs one at a time for a key.
        int users;
    }
}
