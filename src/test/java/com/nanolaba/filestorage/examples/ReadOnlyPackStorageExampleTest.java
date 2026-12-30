package com.nanolaba.filestorage.examples;

import com.nanolaba.filestorage.plain.FileStorage;
import com.nanolaba.filestorage.plain.PackStorage;
import com.nanolaba.filestorage.plain.ReadOnlyFileStorage;
import com.nanolaba.filestorage.plain.ReadOnlyPackStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Reading a PackStorage while another application writes it, as in the README.
 */
class ReadOnlyPackStorageExampleTest {

    @TempDir
    Path dir;

    @Test
    void theReaderFollowsTheWriter() throws Exception {
        Path root = dir.resolve("pack");
        FileStorage files = new FileStorage();
        files.setRootDirectory(dir.resolve("large").toString());
        files.init();

        try (PackStorage writer = new PackStorage()) {
            writer.setRootDirectory(root.toString());
            writer.setLargeStorage(files);
            writer.setMaxPackedSize(3);
            writer.init();
            writer.save(1L, new ByteArrayInputStream(new byte[3]));

            // nrg:begin:readonlypack
            ReadOnlyFileStorage large = new ReadOnlyFileStorage();
            large.setRootDirectory(dir.resolve("large").toString());
            large.init();

            ReadOnlyPackStorage reader = new ReadOnlyPackStorage();
            reader.setRootDirectory(root.toString());
            reader.setLargeStorage(large);
            reader.init();
            long size = reader.size(1L);
            // nrg:end:readonlypack

            assertEquals(3, size);
            writer.save(1L, new ByteArrayInputStream(new byte[4]));
            assertEquals(4, reader.size(1L));
        }
    }
}
