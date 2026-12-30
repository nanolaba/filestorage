package com.nanolaba.filestorage.plain;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;

/**
 * What a {@link PackStorage} asks of the disk where the moment or a failure matters: a class of its own, so that the
 * tests see it and make it fail on every system.
 */
class PackDisk {

    DirectorySync directorySync = new DirectorySync();

    /**
     * Forces a file to the disk.
     */
    void force(RandomAccessFile file) throws IOException {
        file.getFD().sync();
    }

    /**
     * Takes the names before the reader looks at the end of the current segment.
     */
    List<Path> list(Path root) throws IOException {
        return PackSegment.files(root);
    }

    /**
     * Opens a segment to read a file from it. Every read opens it: an interrupt closes the channel of its thread, and
     * Windows can delete a segment that is open in this way.
     */
    FileChannel open(Path file) throws IOException {
        return FileChannel.open(file, StandardOpenOption.READ);
    }

    /**
     * Opens the file that is locked while a storage is open.
     */
    FileChannel openLock(Path file) throws IOException {
        return FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
    }

    /**
     * Deletes a file, if it is there.
     */
    void delete(Path file) throws IOException {
        Files.deleteIfExists(file);
    }
}
