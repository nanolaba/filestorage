package com.nanolaba.filestorage.examples;

// nrg:begin:library-imports
import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StorageFileNotFoundException;
import com.nanolaba.filestorage.plain.FileStorage;
// nrg:end:library-imports
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

// nrg:begin:jdk-imports
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
// nrg:end:jdk-imports
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The quick start of the README: the code between the region markers is shown there as it is, and the assertions
 * after it check what its comments say.
 */
class QuickStartExample {

    @TempDir
    Path root;

    @Test
    void quickStart() throws Exception {
        // nrg:begin:quickstart
        FileStorage storage = new FileStorage();
        storage.setRootDirectory(root.toString());   // the directory of the files, here a Path
        storage.init();

        byte[] content = "Hello, storage".getBytes(StandardCharsets.UTF_8);
        SaveResult saved = storage.save(1234567L, new ByteArrayInputStream(content)); // <root>/123/456/7.dt
        long bytes = saved.getBytesSaved();  // 14
        String sha256 = saved.getSha256();   // of the content, to check the file later

        String text;
        try (InputStream in = storage.readAsStream(1234567L)) {
            text = new String(in.readAllBytes(), StandardCharsets.UTF_8);  // "Hello, storage"
        }

        storage.delete(1234567L);
        boolean found;
        try {
            storage.readAsStream(1234567L).close();
            found = true;
        } catch (StorageFileNotFoundException e) {
            found = false;                   // no such file: a 404, not a failure of the storage
        }
        // nrg:end:quickstart

        assertEquals(14L, bytes);
        assertEquals(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(content)), sha256);
        assertEquals("Hello, storage", text);
        assertFalse(found);
        assertTrue(Files.isDirectory(root.resolve("123").resolve("456")));
        assertFalse(Files.exists(root.resolve("123").resolve("456").resolve("7.dt")));
    }
}
