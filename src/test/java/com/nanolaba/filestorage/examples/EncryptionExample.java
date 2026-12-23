package com.nanolaba.filestorage.examples;

import com.nanolaba.filestorage.encrypted.EncryptedProxyStorage;
import com.nanolaba.filestorage.gzip.GzipProxyStorage;
import com.nanolaba.filestorage.plain.FileStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/**
 * Files encrypted on the disk, as the README shows it.
 */
class EncryptionExample {

    @TempDir
    Path root;

    private static String newKey() {
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        return Base64.getEncoder().encodeToString(key);
    }

    @Test
    void theFilesAreEncryptedAndTheKeyIsChanged() throws Exception {
        FileStorage files = new FileStorage();
        files.setRootDirectory(root.toString());
        files.setDatafileExtension("enc");
        files.init();
        String key = newKey();
        InputStream input = new ByteArrayInputStream("a personal letter".getBytes(StandardCharsets.UTF_8));

        // nrg:begin:encrypt
        EncryptedProxyStorage encrypted = new EncryptedProxyStorage();
        encrypted.setOriginalStorage(files);     // the files on the disk
        encrypted.setKey(key);                   // openssl rand -base64 32, kept apart from the files
        encrypted.init();

        GzipProxyStorage storage = new GzipProxyStorage();
        storage.setOriginalStorage(encrypted);   // compressed first: encrypted data does not compress
        storage.init();

        storage.save(7L, input);
        // nrg:end:encrypt

        assertEquals(17L, storage.size(7L));
        assertFalse(Files.readString(root.resolve("7.enc"), StandardCharsets.ISO_8859_1).contains("letter"));

        String newKey = newKey();
        // nrg:begin:reencrypt
        EncryptedProxyStorage rotated = new EncryptedProxyStorage();
        rotated.setOriginalStorage(files);
        rotated.setKey(newKey);                  // encrypts every file saved from now on
        rotated.setPreviousKeys(List.of(key));   // still reads the files encrypted before
        rotated.init();

        long changed = rotated.reencrypt();      // in a background thread, while the application works
        // nrg:end:reencrypt

        assertEquals(1L, changed);
        rotated.setPreviousKeys(List.of());
        rotated.init();
        storage.setOriginalStorage(rotated);
        try (InputStream in = storage.readAsStream(7L)) {
            assertEquals("a personal letter", new String(in.readAllBytes(), StandardCharsets.UTF_8));
        }
    }
}
