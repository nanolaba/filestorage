package com.nanolaba.filestorage.plain;

import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Where a {@link DeduplicatingStorage} keeps its contents: the one with the SHA-256 {@code abcd…} is {@code ab/cd/}
 * {@code abcd….dt}, and a file that is being written is a {@code *.tmp} in the directory itself, since its hash is not
 * known yet.
 */
record ContentFiles(Path directory) {

    static final String TEMP_SUFFIX = ".tmp";

    private static final Pattern NAME = Pattern.compile("([0-9a-f]{64})\\.dt");

    /**
     * What to do with every content.
     */
    interface Action {
        void accept(String sha256, Path file, long size) throws IOException;
    }

    Path file(String sha256) {
        return directory.resolve(sha256.substring(0, 2)).resolve(sha256.substring(2, 4)).resolve(sha256 + ".dt");
    }

    Path newTemporaryFile() {
        return directory.resolve(UUID.randomUUID() + TEMP_SUFFIX);
    }

    /**
     * Calls the action with every content. Any other file is skipped, one with the name of a content in the wrong place
     * too.
     */
    void forEach(Action action) throws IOException {
        Files.walkFileTree(directory, new Visitor(action));
    }

    /**
     * How many contents there are.
     */
    long count() throws IOException {
        long[] count = new long[1];
        forEach((sha256, file, size) -> count[0]++);
        return count[0];
    }

    /**
     * The size of all contents.
     */
    long size() throws IOException {
        long[] total = new long[1];
        forEach((sha256, file, size) -> total[0] += size);
        return total[0];
    }

    final class Visitor extends SimpleFileVisitor<Path> {

        private final Action action;

        Visitor(Action action) {
            this.action = action;
        }

        @Override
        public FileVisitResult visitFile(Path file, BasicFileAttributes attributes) throws IOException {
            Matcher name = NAME.matcher(file.getFileName().toString());
            if (name.matches() && file(name.group(1)).equals(file)) {
                action.accept(name.group(1), file, attributes.size());
            }
            return FileVisitResult.CONTINUE;
        }

        /**
         * A file can be swept while the directory is walked; without the directory itself nothing can be said.
         */
        @Override
        public FileVisitResult visitFileFailed(Path file, IOException e) throws IOException {
            if (e instanceof NoSuchFileException && !file.equals(directory)) {
                return FileVisitResult.CONTINUE;
            }
            throw e;
        }
    }
}
