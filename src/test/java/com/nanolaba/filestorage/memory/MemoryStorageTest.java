package com.nanolaba.filestorage.memory;

import com.nanolaba.filestorage.AbstractStorageTest;
import com.nanolaba.filestorage.DayInfo;
import com.nanolaba.filestorage.IStorageInfo;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.TestClock;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class MemoryStorageTest extends AbstractStorageTest<MemoryStorage> {

    @Override
    protected MemoryStorage createStorage(Path dir) {
        return new MemoryStorage();
    }

    @Override
    protected long maxFileSize() {
        return Integer.MAX_VALUE - 8;
    }

    @Test
    void storageInfoCountsAReplacedFileOnce() throws Exception {
        storage.save(1L, bytes("12345"));
        storage.save(1L, bytes("12"));
        storage.save(2L, bytes("123"));

        IStorageInfo info = storage.getStorageInfo();
        assertEquals(2L, info.getFileCount());
        assertEquals(5L, info.getTotalSize());

        storage.delete(2L);

        assertEquals(1L, info.getFileCount());
        assertEquals(2L, info.getTotalSize());
    }

    private static final Instant START = Instant.parse("2026-03-01T10:00:00Z");

    @Test
    void eachDayCountsItsSavesReplacementsAndDeletes() throws Exception {
        TestClock clock = new TestClock(START, ZoneOffset.UTC);
        MemoryStorage storage = new MemoryStorage();
        storage.setClock(clock);

        storage.save(1L, bytes("12345"));
        clock.advance(Duration.ofDays(1));
        storage.save(1L, bytes("12"));
        storage.save(2L, bytes("123"));
        clock.advance(Duration.ofDays(1));
        storage.delete(2L);

        IStorageInfo info = storage.getStorageInfo();
        LocalDate day1 = LocalDate.of(2026, 3, 1);
        assertEquals(List.of(
                new DayInfo(day1, 1, 5, 0, 0, 1, 5, -1, -1, true),
                new DayInfo(day1.plusDays(1), 2, 5, 1, 5, 2, 5, -1, -1, true),
                new DayInfo(day1.plusDays(2), 0, 0, 1, 3, 1, 2, -1, -1, true)),
                info.getDays(LocalDate.MIN, LocalDate.MAX));
        assertEquals(List.of(new DayInfo(day1.plusDays(1), 2, 5, 1, 5, 2, 5, -1, -1, true)),
                info.getDays(day1.plusDays(1), day1.plusDays(1)));
        assertEquals(ZoneOffset.UTC, info.getZone());
        assertNull(info.getLastRebuild());
    }

    @Test
    void theCreationTimeIsWhenTheStorageWasMade() throws Exception {
        MemoryStorage storage = new MemoryStorage();
        storage.setClock(new TestClock(START, ZoneOffset.UTC));

        assertEquals(START, storage.getStorageInfo().getCreated());
    }

    @Test
    void concurrentSavesKeepTheTotalSizeExact() throws Exception {
        inParallel(2000, id -> storage.save(id % 500, bytes("123")));

        assertEquals(500L, storage.getStorageInfo().getFileCount());
        assertEquals(1500L, storage.getStorageInfo().getTotalSize());
    }

    @Test
    void aSecondCommitSaysWhyItIsRefused() throws Exception {
        StagedSave committed = storage.stage(1L, bytes("1"));
        committed.commit();
        StagedSave discarded = storage.stage(2L, bytes("2"));
        discarded.discard();

        assertEquals("The file for id '1' is committed already",
                assertThrows(IllegalStateException.class, committed::commit).getMessage());
        assertEquals("The file for id '2' is discarded already",
                assertThrows(IllegalStateException.class, discarded::commit).getMessage());
    }

    @Test
    void discardingACommittedFileKeepsIt() throws Exception {
        StagedSave staged = storage.stage(1L, bytes("1"));
        staged.commit();

        staged.discard();

        assertEquals("1", text(storage.readAsStream(1L)));
        assertEquals("The file for id '1' is committed already",
                assertThrows(IllegalStateException.class, staged::commit).getMessage());
    }

    @Test
    void aFailingOutputFailsTheRead() throws Exception {
        storage.save(1L, bytes("123"));
        IOException failure = new IOException("the client went away");

        StorageException e = assertThrows(StorageException.class, () -> storage.read(1L, new OutputStream() {
            @Override
            public void write(int b) throws IOException {
                throw failure;
            }

            @Override
            public void write(byte[] b, int off, int len) throws IOException {
                throw failure;
            }
        }));

        assertSame(failure, e.getCause());
        assertEquals(1L, e.getFileId());
    }

    @Test
    void theRebuildChangesNothing() throws Exception {
        storage.save(1L, bytes("123"));

        storage.rebuild();

        assertEquals(1L, storage.getStorageInfo().getFileCount());
        assertEquals(3L, storage.getStorageInfo().getTotalSize());
    }
}
