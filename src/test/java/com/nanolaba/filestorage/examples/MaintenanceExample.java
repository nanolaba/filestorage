package com.nanolaba.filestorage.examples;

import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.fallback.FallbackStorage;
import com.nanolaba.filestorage.gzip.GzipProxyStorage;
import com.nanolaba.filestorage.plain.FileStorage;
import com.nanolaba.filestorage.plain.ReadOnlyFileStorage;
import com.nanolaba.filestorage.util.PlainToGzipConverter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Cleaning up, reading the storage of another application and moving to gzip, as the README shows them.
 */
class MaintenanceExample {

    @TempDir
    Path root;

    private FileStorage plain() throws Exception {
        FileStorage storage = new FileStorage();
        storage.setRootDirectory(root.toString());
        storage.init();
        return storage;
    }

    private static InputStream input(String text) {
        return new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void orphansAreDeleted() throws Exception {
        IStorage storage = plain();
        for (long id = 1; id <= 5; id++) {
            storage.save(id, input("file " + id));
        }
        Set<Long> referenced = Set.of(2L, 4L);

        // nrg:begin:cleanup
        List<Long> orphans = new ArrayList<>();
        storage.forEachId(id -> {                  // every stored id, in no particular order
            if (!referenced.contains(id)) {        // the ids the database refers to
                orphans.add(id);
            }
        });
        for (Long id : orphans) {
            storage.delete(id);
        }
        // nrg:end:cleanup

        List<Long> left = new ArrayList<>();
        storage.forEachId(left::add);
        left.sort(null);
        assertEquals(List.of(2L, 4L), left);
    }

    @Test
    void anotherApplicationsStorageIsOnlyRead() throws Exception {
        plain().save(3L, input("written by another application"));

        // nrg:begin:readonly
        ReadOnlyFileStorage storage = new ReadOnlyFileStorage();
        storage.setRootDirectory(root.toString());  // a storage another application writes
        storage.init();                             // creates, writes and starts nothing

        String text;
        try (InputStream in = storage.readAsStream(3L)) {
            text = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        // storage.save(...) and storage.delete(...) throw UnsupportedOperationException
        // nrg:end:readonly

        assertEquals("written by another application", text);
        assertThrows(UnsupportedOperationException.class, () -> storage.delete(3L));
        assertTrue(storage.isExists(3L));
    }

    @Test
    void theFilesMoveWhileTheApplicationWorks() throws Exception {
        FileStorage plain = plain();
        plain.save(5L, input("saved before"));
        Path newRoot = root.resolve("gzip");

        // nrg:begin:migrate
        FileStorage files = new FileStorage();
        files.setRootDirectory(newRoot.toString());  // a directory of its own
        files.setDatafileExtension("gz");
        files.init();
        GzipProxyStorage gzip = new GzipProxyStorage();
        gzip.setOriginalStorage(files);
        gzip.init();

        FallbackStorage storage = new FallbackStorage();
        storage.setPrimary(gzip);                    // every save goes here
        storage.setPrevious(plain);                  // read until its files have moved
        storage.init();                              // the application uses this storage from now on

        long moved = storage.migrate();              // in a background thread, while the application works
        // nrg:end:migrate

        assertEquals(1L, moved);
        assertFalse(plain.isExists(5L));
        try (InputStream in = gzip.readAsStream(5L)) {
            assertEquals("saved before", new String(in.readAllBytes(), StandardCharsets.UTF_8));
        }
    }

    @Test
    void plainFilesBecomeGzip() throws Exception {
        plain().save(5L, input("plain text"));

        // nrg:begin:convert
        PlainToGzipConverter converter = new PlainToGzipConverter();
        converter.setRootFolder(root.toString());
        converter.startConversion();                 // every 5.dt becomes 5.gz, run it while nothing writes

        FileStorage files = new FileStorage();
        files.setRootDirectory(root.toString());
        files.setDatafileExtension("gz");            // storage.properties says gz now
        files.init();

        GzipProxyStorage storage = new GzipProxyStorage();
        storage.setOriginalStorage(files);
        storage.init();
        // nrg:end:convert

        assertFalse(Files.exists(root.resolve("5.dt")));
        assertTrue(Files.exists(root.resolve("5.gz")));
        try (InputStream in = storage.readAsStream(5L)) {
            assertEquals("plain text", new String(in.readAllBytes(), StandardCharsets.UTF_8));
        }
    }
}
