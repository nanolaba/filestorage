package com.nanolaba.filestorage.plain;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static com.nanolaba.filestorage.plain.PackRoots.opened;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

class ReadOnlyPackStorageCompactionTest {

    @TempDir
    Path root;

    @Test
    void aFileCopiedOutOfTheLastSegmentIsStillReadable() throws Exception {
        try (PackStorage writer = opened(root)) {
            writer.save(1L, bytes("first"));
            writer.save(1L, bytes("second"));
            writer.save(1L, bytes("third"));
            var reader = PackRoots.reader(root);

            writer.rebuild();

            assertFalse(Files.exists(root.resolve("000001.pack")));
            assertEquals("third", text(reader.readAsStream(1L)));
        }
    }

    @Test
    void aDeleteWhoseMarkWasDroppedIsSeenByEveryReader() throws Exception {
        // One file per segment. The readers stop in segment 2, which stays unchanged.
        try (PackStorage writer = opened(root, 24 + 48)) {
            writer.save(1L, bytes("one"));
            writer.save(2L, bytes("two"));
            // Each call has to update its own index.
            var existence = PackRoots.reader(root);
            var sizes = PackRoots.reader(root);
            var listing = PackRoots.reader(root);
            var count = PackRoots.reader(root).getStorageInfo();
            var total = PackRoots.reader(root).getStorageInfo();

            writer.delete(1L);
            writer.rebuild();

            assertFalse(Files.exists(root.resolve("000001.pack")));
            assertFalse(Files.exists(root.resolve("000003.pack")));
            assertEquals(PackSegment.HEADER_SIZE, Files.size(root.resolve("000004.pack")), "no delete mark");
            assertFalse(existence.isExists(1L));
            assertEquals(0, sizes.size(1L));
            List<Long> ids = new ArrayList<>();
            listing.forEachId(ids::add);
            assertEquals(List.of(2L), ids);
            assertEquals(1, count.getFileCount());
            assertEquals(3, total.getTotalSize());
        }
    }
}
