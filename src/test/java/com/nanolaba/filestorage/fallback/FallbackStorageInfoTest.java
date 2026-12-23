package com.nanolaba.filestorage.fallback;

import com.nanolaba.filestorage.DayInfo;
import com.nanolaba.filestorage.IStorageInfo;
import com.nanolaba.filestorage.TestClock;
import com.nanolaba.filestorage.memory.MemoryStorage;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.fallback.FallbackMemoryStorageTest.fallback;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * The statistics of a {@link FallbackStorage} are those of both storages together.
 */
class FallbackStorageInfoTest {

    private static final LocalDate DAY = LocalDate.of(2026, 3, 1);

    /**
     * A storage that only has an info, with the given values.
     */
    private static MemoryStorage withInfo(Instant created, Instant lastRebuild, ZoneId zone, DayInfo... days) {
        return new MemoryStorage() {
            @Override
            public IStorageInfo getStorageInfo() {
                return new IStorageInfo() {
                    @Override
                    public long getFileCount() {
                        return days[days.length - 1].files();
                    }

                    @Override
                    public long getTotalSize() {
                        return days[days.length - 1].bytes();
                    }

                    @Override
                    public Instant getCreated() {
                        return created;
                    }

                    @Override
                    public Instant getLastRebuild() {
                        return lastRebuild;
                    }

                    @Override
                    public ZoneId getZone() {
                        return zone;
                    }

                    @Override
                    public List<DayInfo> getDays(LocalDate from, LocalDate to) {
                        assertEquals(DAY.minusDays(9), from);
                        assertEquals(DAY.plusDays(9), to);
                        return List.of(days);
                    }
                };
            }
        };
    }

    @Test
    void theValuesOfADayAddUp() throws Exception {
        Instant early = Instant.parse("2026-01-01T00:00:00Z");
        Instant late = Instant.parse("2026-02-01T00:00:00Z");
        MemoryStorage primary = withInfo(late, early, ZoneId.of("Europe/Berlin"),
                new DayInfo(DAY, 1, 10, 2, 20, 3, 30, 1000, 900, true),
                new DayInfo(DAY.plusDays(1), 4, 40, 5, 50, 6, 60, -1, -1, true));
        MemoryStorage previous = withInfo(early, late, ZoneOffset.UTC,
                new DayInfo(DAY.minusDays(1), 7, 70, 8, 80, 9, 90, 500, 400, true),
                new DayInfo(DAY, 100, 1000, 200, 2000, 300, 3000, 500, 300, false),
                new DayInfo(DAY.plusDays(1), 400, 4000, 500, 5000, 600, 6000, 500, 200, true));

        IStorageInfo info = fallback(primary, previous).getStorageInfo();

        assertEquals(606L, info.getFileCount());
        assertEquals(6060L, info.getTotalSize());
        assertEquals(ZoneId.of("Europe/Berlin"), info.getZone());
        assertEquals(List.of(
                new DayInfo(DAY.minusDays(1), 7, 70, 8, 80, 9, 90, 500, 400, true),
                new DayInfo(DAY, 101, 1010, 202, 2020, 303, 3030, 1000, 900, false),
                new DayInfo(DAY.plusDays(1), 404, 4040, 505, 5050, 606, 6060, 500, 200, true)),
                info.getDays(DAY.minusDays(9), DAY.plusDays(9)));
    }

    @Test
    void aDayIsExactIfItIsInBoth() throws Exception {
        DayInfo exact = new DayInfo(DAY, 0, 0, 0, 0, 0, 0, -1, -1, true);
        DayInfo restored = new DayInfo(DAY, 0, 0, 0, 0, 0, 0, -1, -1, false);
        for (DayInfo primary : List.of(exact, restored)) {
            for (DayInfo previous : List.of(exact, restored)) {
                IStorageInfo info = fallback(withInfo(null, null, ZoneOffset.UTC, primary),
                        withInfo(null, null, ZoneOffset.UTC, previous)).getStorageInfo();

                assertEquals(List.of(primary == exact && previous == exact ? exact : restored),
                        info.getDays(DAY.minusDays(9), DAY.plusDays(9)));
            }
        }
    }

    @Test
    void theEarlierTimesCount() throws Exception {
        Instant early = Instant.parse("2026-01-01T00:00:00Z");
        Instant late = Instant.parse("2026-02-01T00:00:00Z");
        DayInfo day = new DayInfo(DAY, 0, 0, 0, 0, 0, 0, -1, -1, true);
        MemoryStorage first = withInfo(early, early, ZoneOffset.UTC, day);
        MemoryStorage second = withInfo(late, late, ZoneOffset.UTC, day);
        MemoryStorage neverWalked = withInfo(late, null, ZoneOffset.UTC, day);

        assertEquals(early, fallback(first, second).getStorageInfo().getCreated());
        assertEquals(early, fallback(second, first).getStorageInfo().getCreated());
        assertEquals(early, fallback(first, second).getStorageInfo().getLastRebuild());
        assertEquals(early, fallback(second, first).getStorageInfo().getLastRebuild());
        assertNull(fallback(first, neverWalked).getStorageInfo().getLastRebuild());
        assertNull(fallback(neverWalked, first).getStorageInfo().getLastRebuild());
    }

    /**
     * A move is a delete from one storage and a save to the other, on the day of the move.
     */
    @Test
    void aMovedFileCountsOnTheDayOfTheMove() throws Exception {
        TestClock clock = new TestClock(Instant.parse("2026-03-01T10:00:00Z"), ZoneOffset.UTC);
        MemoryStorage previous = new MemoryStorage();
        previous.setClock(clock);
        previous.save(1L, bytes("12345"));
        clock.advance(Duration.ofDays(2));
        MemoryStorage primary = new MemoryStorage();
        primary.setClock(clock);
        FallbackStorage storage = fallback(primary, previous);

        storage.migrate();

        assertEquals(List.of(
                new DayInfo(DAY, 1, 5, 0, 0, 1, 5, -1, -1, true),
                new DayInfo(DAY.plusDays(1), 0, 0, 0, 0, 1, 5, -1, -1, true),
                new DayInfo(DAY.plusDays(2), 1, 5, 1, 5, 1, 5, -1, -1, true)),
                storage.getStorageInfo().getDays(LocalDate.MIN, LocalDate.MAX));
    }
}
