package com.nanolaba.filestorage.examples;

import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.plain.FileStorage;
import com.nanolaba.filestorage.plain.RecordStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * A small value for every file, as the README shows it.
 */
class RecordsExample {

    @TempDir
    Path root;

    @Test
    void hashesAsRecords() throws Exception {
        FileStorage files = new FileStorage();
        files.setRootDirectory(root.toString());
        files.init();
        byte[] content = "attachment".getBytes(StandardCharsets.UTF_8);
        InputStream input = new ByteArrayInputStream(content);

        // nrg:begin:records
        RecordStorage hashes = new RecordStorage();
        hashes.setRootDirectory(root.resolve("hashes").toString());
        hashes.setRecordSize(64);                          // up to 59 bytes; 32 bytes hold up to 27
        hashes.init();

        SaveResult saved = files.save(1234567L, input);
        byte[] sha256 = HexFormat.of().parseHex(saved.getSha256());
        hashes.save(1234567L, new ByteArrayInputStream(sha256));   // a record of <root>/hashes/18.rec

        byte[] expected;
        try (InputStream in = hashes.readAsStream(1234567L)) {
            expected = in.readAllBytes();
        }
        // nrg:end:records

        assertArrayEquals(MessageDigest.getInstance("SHA-256").digest(content), expected);
        assertEquals((1234567L % 65536 + 1) * 64, Files.size(root.resolve("hashes/18.rec")));
        hashes.save(1L, new ByteArrayInputStream(new byte[59]));
        assertThrows(StorageException.class, () -> hashes.save(1L, new ByteArrayInputStream(new byte[60])));
    }
}
