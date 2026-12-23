package com.nanolaba.filestorage.examples;

import com.nanolaba.filestorage.plain.DeduplicatingStorage;
import com.nanolaba.filestorage.plain.DeduplicatingStorageInfo;
import com.nanolaba.filestorage.plain.FileStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Path;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Equal files stored once, as the README shows it.
 */
class DeduplicationExample {

    @TempDir
    Path root;

    private static InputStream form() {
        return new ByteArrayInputStream(new byte[1000]);
    }

    @Test
    void copiesAreStoredOnce() throws Exception {
        // nrg:begin:deduplicate
        DeduplicatingStorage storage = new DeduplicatingStorage();
        storage.setRootDirectory(root.toString());
        storage.init();

        storage.save(1L, form());
        storage.save(2L, form());                    // the same content: only a reference is added

        DeduplicatingStorageInfo info = storage.getStorageInfo();
        long files = info.getReferencedSize();       // 2000 bytes, both files
        long stored = info.getTotalSize();           // 1000 bytes, their content once

        storage.rebuild();                           // every night: deletes contents without a file
        // nrg:end:deduplicate

        assertEquals(2000, files);
        assertEquals(1000, stored);
    }

    @Test
    void theCopiesOfAStorageAreMeasured() throws Exception {
        FileStorage storage = new FileStorage();
        storage.setRootDirectory(root.toString());
        storage.init();
        storage.save(1L, form());
        storage.save(2L, form());
        storage.save(3L, new ByteArrayInputStream(new byte[]{1, 2, 3}));

        // nrg:begin:copies
        MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
        Set<String> contents = new HashSet<>();
        long[] repeated = new long[1];
        storage.forEachId(id -> {
            storage.read(id, new DigestOutputStream(OutputStream.nullOutputStream(), sha256));
            if (!contents.add(HexFormat.of().formatHex(sha256.digest()))) {
                repeated[0] += storage.size(id);     // the bytes a DeduplicatingStorage would save
            }
        });
        // nrg:end:copies

        assertEquals(1000, repeated[0]);
    }
}
