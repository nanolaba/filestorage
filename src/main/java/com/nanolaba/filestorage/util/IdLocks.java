package com.nanolaba.filestorage.util;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * A lock for each id: operations on one id run one at a time, operations on different ids never wait for each other.
 * A lock exists only while someone holds or waits for it, so the map does not grow with the number of ids.
 * <p>
 * For the storages of this library; not a part of their API.
 */
public final class IdLocks {

    private final ConcurrentHashMap<Long, Entry> locks = new ConcurrentHashMap<>();

    public interface Action<T, E extends Exception> {
        T run() throws E;
    }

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

    private static final class Entry {
        final ReentrantLock lock = new ReentrantLock();
        // Changed only inside compute() of the map, which runs one at a time for a key.
        int users;
    }
}
