package com.nanolaba.filestorage.plain;

import java.io.Closeable;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Path;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Keeps a root for one instance of a storage, in this process and among all: a lock on {@code storage.lock} in the root.
 */
final class RootLock implements Closeable {

    /**
     * The roots taken in this process, which come first: on Linux a process loses its lock on a file as soon as it closes
     * that file anywhere, so the refused instance must not even open it.
     */
    private static final Set<Path> TAKEN = ConcurrentHashMap.newKeySet();

    private final Path root;
    private final FileChannel file;

    private RootLock(Path root, FileChannel file) {
        this.root = root;
        this.file = file;
    }

    /**
     * Takes the root, or returns {@code null} if somebody has it.
     */
    static RootLock take(Path root, PackDisk disk) throws IOException {
        Path real = root.toRealPath();
        if (!TAKEN.add(real)) {
            return null;
        }
        RootLock taken = null;
        try {
            FileChannel file = disk.openLock(real.resolve("storage.lock"));
            if (isLocked(file)) {
                taken = new RootLock(real, file);
            } else {
                file.close();
            }
        } finally {
            if (taken == null) {
                TAKEN.remove(real);
            }
        }
        return taken;
    }

    private static boolean isLocked(FileChannel file) throws IOException {
        try {
            FileLock lock = file.tryLock();
            return lock != null;
        } catch (OverlappingFileLockException e) {
            return false; // by this process, but another class loader or another path of the root
        }
    }

    @Override
    public void close() throws IOException {
        try {
            file.close();
        } finally {
            TAKEN.remove(root);
        }
    }
}
