package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.StorageException;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;

import static com.nanolaba.filestorage.TestStreams.text;

/**
 * What the tests of {@link PackStorage} do with its root behind its back.
 */
final class PackRoots {

    private PackRoots() {
    }

    /**
     * A storage that is not initialized. It doesn't force its files, which is slow on the Windows runners of CI;
     * PackStorageDurabilityTest checks the forcing.
     */
    static PackStorage storage(Path root) {
        PackStorage storage = new PackStorage();
        storage.setRootDirectory(root.toString());
        storage.setSyncOnSave(false);
        return storage;
    }

    static PackStorage opened(Path root) throws StorageException {
        PackStorage storage = storage(root);
        storage.init();
        return storage;
    }

    static ReadOnlyPackStorage reader(Path root) throws StorageException {
        ReadOnlyPackStorage reader = new ReadOnlyPackStorage();
        reader.setRootDirectory(root.toString());
        reader.init();
        return reader;
    }

    /**
     * A storage whose segments are full after this many bytes.
     */
    static PackStorage opened(Path root, int segmentSize) throws StorageException {
        PackStorage storage = storage(root);
        storage.setSegmentSize(segmentSize);
        storage.init();
        return storage;
    }

    /**
     * What the disk holds when the process is killed now: a copy of the root of a storage that is open.
     */
    static Path killed(Path root) throws IOException {
        Path copy = Files.createTempDirectory(root.getParent(), "killed");
        try (DirectoryStream<Path> files = Files.newDirectoryStream(root)) {
            for (Path file : files) {
                // Windows doesn't let anybody read the locked file.
                if (!file.endsWith("storage.lock")) {
                    Files.copy(file, copy.resolve(file.getFileName()));
                }
            }
        }
        return copy;
    }

    static TreeSet<String> names(Path root) throws IOException {
        TreeSet<String> names = new TreeSet<>();
        try (DirectoryStream<Path> files = Files.newDirectoryStream(root)) {
            files.forEach(file -> names.add(file.getFileName().toString()));
        }
        return names;
    }

    /**
     * The ids and the contents of all files.
     */
    static Map<Long, String> contents(IStorage storage) throws StorageException {
        Map<Long, String> contents = new TreeMap<>();
        storage.forEachId(id -> {
            try {
                contents.put(id, text(storage.readAsStream(id)));
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        });
        return contents;
    }

    /**
     * What a storage finds in a root, which it opens and closes.
     */
    static Map<Long, String> contents(Path root) throws StorageException {
        try (PackStorage storage = opened(root)) {
            return contents(storage);
        }
    }

    static void overwrite(Path file, long position, byte[] bytes) throws IOException {
        try (RandomAccessFile out = new RandomAccessFile(file.toFile(), "rw")) {
            out.seek(position);
            out.write(bytes);
        }
    }

    /**
     * Changes one bit of a file.
     */
    static void damage(Path file, long position) throws IOException {
        try (RandomAccessFile out = new RandomAccessFile(file.toFile(), "rw")) {
            out.seek(position);
            int b = out.read();
            out.seek(position);
            out.write(b ^ 1);
        }
    }
}
