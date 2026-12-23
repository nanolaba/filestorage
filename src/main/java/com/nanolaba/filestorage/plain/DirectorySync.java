package com.nanolaba.filestorage.plain;

import com.nanolaba.logging.LOG;

import java.io.File;
import java.io.IOException;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * Forces directories to the disk, that is the names of the files in them. The files are saved by then, so a failure is
 * only logged, and only the first one: a file system that can't do it once never can.
 */
class DirectorySync {

    /**
     * Whether the storage runs on Windows, which can't open a directory to force it; a field, so that the tests take
     * both ways on every system.
     */
    boolean windows = File.separatorChar == '\\';

    private volatile boolean failed;

    /**
     * Opens a directory to force it; a method of its own, since Windows can't do it.
     */
    FileChannel open(Path directory) throws IOException {
        return FileChannel.open(directory, StandardOpenOption.READ);
    }

    void force(Path directory) {
        if (windows || failed) {
            return;
        }
        try (FileChannel channel = open(directory)) {
            channel.force(true);
        } catch (ClosedByInterruptException e) {
            // Not a failure of the disk: again, and the interrupt is left to the caller.
            Thread.interrupted();
            force(directory);
            Thread.currentThread().interrupt();
        } catch (IOException | RuntimeException e) {
            failed = true;
            LOG.warn(e, "Can't write the directory {} to the disk; a file saved just before a power loss may be lost",
                    directory);
        }
    }
}
