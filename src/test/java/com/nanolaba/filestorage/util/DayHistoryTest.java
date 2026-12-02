package com.nanolaba.filestorage.util;

import com.nanolaba.filestorage.DayInfo;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DayHistoryTest {

    static final ZoneId UTC = ZoneId.of("UTC");
    static final LocalDate D1 = LocalDate.of(2026, 3, 1);
    static final LocalDate D2 = D1.plusDays(1);
    static final LocalDate D3 = D1.plusDays(2);
    static final Instant CREATED = Instant.parse("2026-03-01T09:00:00Z");

    DayHistory history;

    @BeforeEach
    void setUp() {
        history = new DayHistory(CREATED, D2, UTC);
        DayChanges c = new DayChanges();
        c.saved(D1, 5);
        c.removed(D2, D1, 5);
        c.saved(D2, 2);
        c.saved(D2, 3);
        c.removed(D3, D2, 3);
        history.apply(c);
    }

    @Test
    void addedIsKeptPlusGoneAndPastDaysStayAsTheyWere() {
        List<DayInfo> days = history.days(D1, D3, D3, new DayChanges());
        assertEquals(new DayInfo(D1, 1, 5, 0, 0, 1, 5, -1, -1, false), days.get(0));
        assertEquals(new DayInfo(D2, 2, 5, 1, 5, 2, 5, -1, -1, true), days.get(1));
        assertEquals(new DayInfo(D3, 0, 0, 1, 3, 1, 2, -1, -1, true), days.get(2));
    }

    @Test
    void everyDayFromCreationToTodayIsListed() {
        DayHistory h = new DayHistory(CREATED, D1, UTC);
        DayChanges c = new DayChanges();
        c.saved(D1, 4);
        h.apply(c);
        List<DayInfo> days = h.days(D1, D1.plusDays(10), D1.plusDays(4), new DayChanges());
        assertEquals(5, days.size());
        assertEquals(D1.plusDays(4), days.get(4).date());
        assertEquals(1, days.get(4).files());
        assertEquals(4, days.get(4).bytes());
        assertEquals(0, days.get(4).addedFiles());
    }

    @Test
    void theRangeIsCutToCreationAndToday() {
        List<DayInfo> days = history.days(D1.minusDays(10), D3.plusDays(10), D3, new DayChanges());
        assertEquals(3, days.size());
        assertEquals(D1, days.get(0).date());
        assertEquals(D3, days.get(2).date());
    }

    @Test
    void daysBeforeFromStillCountInTheTotals() {
        List<DayInfo> days = history.days(D3, D3, D3, new DayChanges());
        assertEquals(1, days.size());
        assertEquals(1, days.get(0).files());
        assertEquals(2, days.get(0).bytes());
    }

    @Test
    void pendingChangesAreIncluded() {
        DayChanges pending = new DayChanges();
        pending.saved(D3, 7);
        DayInfo d3 = history.days(D3, D3, D3, pending).get(0);
        assertEquals(1, d3.addedFiles());
        assertEquals(7, d3.addedBytes());
        assertEquals(2, d3.files());
        assertEquals(2, history.files(pending));
        assertEquals(9, history.bytes(pending));
        assertEquals(1, history.files(new DayChanges()));
    }

    @Test
    void theOpeningBalanceCountsUntilTheWalk() {
        history.setOpening(10, 100);
        assertEquals(11, history.days(D1, D1, D3, new DayChanges()).get(0).files());
        assertEquals(11, history.files(new DayChanges()));
        assertEquals(102, history.bytes(new DayChanges()));
        history.replaceKept(new DayChanges(), new DayChanges());
        assertEquals(0, history.openingFiles());
        assertEquals(0, history.openingBytes());
    }

    @Test
    void replaceKeptKeepsGoneAndRemoved() {
        DayChanges measured = new DayChanges();
        measured.saved(D2, 2);
        history.replaceKept(measured, new DayChanges());
        List<DayInfo> days = history.days(D1, D3, D3, new DayChanges());
        assertEquals(1, days.get(1).removedFiles());
        DayRecord d1 = history.days().get(D1);
        assertEquals(0, d1.keptFiles());
        assertEquals(d1.goneFiles(), days.get(0).addedFiles());
        assertEquals(1, history.days().get(D2).keptFiles());
        assertEquals(2, history.days().get(D2).keptBytes());
    }

    @Test
    void replaceKeptAddsWhatChangedSinceTheWalk() {
        DayChanges measured = new DayChanges();
        measured.saved(D2, 2);
        DayChanges since = new DayChanges();
        since.saved(D2, 6);
        history.replaceKept(measured, since);
        assertEquals(2, history.days().get(D2).keptFiles());
        assertEquals(8, history.days().get(D2).keptBytes());
    }

    @Test
    void derivedValuesAreNeverNegative() {
        DayHistory h = new DayHistory(CREATED, D1, UTC);
        DayChanges c = new DayChanges();
        c.removed(D1, D1, 9);
        h.apply(c);
        assertEquals(0, h.files(new DayChanges()));
        assertEquals(0, h.bytes(new DayChanges()));
        DayInfo d = h.days(D1, D1, D1, new DayChanges()).get(0);
        assertTrue(d.addedFiles() >= 0 && d.addedBytes() >= 0 && d.files() >= 0 && d.bytes() >= 0);
    }

    @Test
    void theLastVolumeMeasureOfADayIsKept() {
        DayChanges c = new DayChanges();
        c.volume(D1, 100, 40);
        c.volume(D1, 100, 30);
        history.apply(c);
        List<DayInfo> days = history.days(D1, D3, D3, new DayChanges());
        assertEquals(100, days.get(0).volumeTotal());
        assertEquals(30, days.get(0).volumeFree());
        assertEquals(-1, days.get(1).volumeFree());
    }

    @Test
    void createdOnlyMovesBack() {
        history.lowerCreated(CREATED.plusSeconds(60));
        assertEquals(CREATED, history.created());
        history.lowerCreated(CREATED.minusSeconds(60));
        assertEquals(CREATED.minusSeconds(60), history.created());
    }

    @Test
    void changesCanBeMergedAndHistoryCopied() {
        DayChanges a = new DayChanges();
        a.saved(D1, 1);
        DayChanges b = new DayChanges();
        b.saved(D1, 2);
        a.addAll(b);
        assertEquals(3, a.days().get(D1).keptBytes());
        assertTrue(new DayChanges().isEmpty());
        DayHistory copy = history.copy();
        copy.put(D1, DayRecord.EMPTY);
        assertEquals(1, history.days().get(D1).goneFiles());
    }
}
