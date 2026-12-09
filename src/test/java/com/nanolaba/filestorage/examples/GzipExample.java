package com.nanolaba.filestorage.examples;

import com.nanolaba.filestorage.gzip.GzipProxyStorage;
import com.nanolaba.filestorage.plain.FileStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.zip.Deflater;
import java.util.zip.GZIPInputStream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Compressed files with their sizes kept, as the README shows it.
 */
class GzipExample {

    @TempDir
    Path root;

    @Test
    void gzipOverFiles() throws Exception {
        Path report = root.resolveSibling(root.getFileName() + "-report.txt");
        Files.writeString(report, "a line of a report\n".repeat(1000));
        try {
            // nrg:begin:gzip
            FileStorage files = new FileStorage();           // <root>/7.gz
            files.setRootDirectory(root.toString());
            files.setDatafileExtension("gz");
            files.init();

            FileStorage sizes = new FileStorage();           // <root>/filesizes/7.size
            sizes.setRootDirectory(root.resolve("filesizes").toString());
            sizes.setDatafileExtension("size");
            sizes.init();

            GzipProxyStorage storage = new GzipProxyStorage();
            storage.setOriginalStorage(files);
            storage.setFilesizeStorage(sizes);               // optional: size() without decompressing
            storage.setCompressionLevel(Deflater.BEST_SPEED);
            storage.init();

            storage.save(7L, Files.newInputStream(report));  // compressed as it is read
            long size = storage.size(7L);                    // 19000, the size before compression
            long stored = files.size(7L);                    // the size on disk
            // nrg:end:gzip

            assertEquals(19000L, size);
            assertTrue(stored < size / 10, "stored " + stored);
            assertEquals("19000", Files.readString(root.resolve("filesizes").resolve("7.size")));
            try (InputStream in = new GZIPInputStream(Files.newInputStream(root.resolve("7.gz")))) {
                assertArrayEquals(Files.readAllBytes(report), in.readAllBytes(), "a standard gzip file");
            }
            try (InputStream in = storage.readAsStream(7L)) {
                assertEquals("a line of a report\n".repeat(1000), new String(in.readAllBytes(),
                        StandardCharsets.UTF_8));
            }
        } finally {
            Files.deleteIfExists(report);
        }
    }
}
