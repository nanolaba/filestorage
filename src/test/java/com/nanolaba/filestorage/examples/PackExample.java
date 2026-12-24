package com.nanolaba.filestorage.examples;

import com.nanolaba.filestorage.plain.FileStorage;
import com.nanolaba.filestorage.plain.PackExport;
import com.nanolaba.filestorage.plain.PackStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Small files in a few large ones, as the README shows it.
 */
class PackExample {

    @TempDir
    Path dir;

    private static InputStream content(int size) {
        return new ByteArrayInputStream(new byte[size]);
    }

    @Test
    void smallFilesArePacked() throws Exception {
        Path root = dir.resolve("pack");
        Path target = dir.resolve("restored");

        // nrg:begin:pack
        FileStorage large = new FileStorage();
        large.setRootDirectory(dir.resolve("large").toString());
        large.init();

        try (PackStorage storage = new PackStorage()) {
            storage.setRootDirectory(root.toString());
            storage.setLargeStorage(large);
            storage.init();

            storage.save(1L, content(3_000));        // into <root>/000001.pack
            storage.save(2L, content(3_000_000));    // more than 1 MB: into large

            storage.rebuild();                       // every night: gives back the space of deleted files
        }
        // nrg:end:pack

        assertTrue(large.isExists(2L));
        assertEquals(1, large.getStorageInfo().getFileCount());

        // nrg:begin:export
        PackExport export = new PackExport(root);    // the root in a backup, for instance
        export.export(1L, target);                   // to <target>/1
        // nrg:end:export

        assertEquals(3_000, Files.size(target.resolve("1")));
    }
}
