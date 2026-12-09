package com.nanolaba.filestorage.util;

import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

class DayRecordTest {

    private static final LocalDate D1 = LocalDate.of(2026, 3, 1);
    private static final LocalDate D2 = D1.plusDays(1);

    @Test
    void plusAddsEveryCount() {
        DayRecord record = new DayRecord(1, 10, 2, 20, 3, 30, 100, 40);

        DayRecord sum = record.plus(new DayRecord(4, 40, 5, 50, 6, 60, -1, -1));

        assertEquals(new DayRecord(5, 50, 7, 70, 9, 90, 100, 40), sum);
    }

    @Test
    void plusTakesTheVolumeOfAMeasureEvenOfZero() {
        DayRecord record = new DayRecord(0, 0, 0, 0, 0, 0, 100, 40);

        assertEquals(new DayRecord(0, 0, 0, 0, 0, 0, 0, 0), record.plus(new DayRecord(0, 0, 0, 0, 0, 0, 0, 0)));
        assertEquals(new DayRecord(0, 0, 0, 0, 0, 0, 200, 50), record.plus(new DayRecord(0, 0, 0, 0, 0, 0, 200, 50)));
    }

    @Test
    void withKeptReplacesOnlyTheKeptCounts() {
        DayRecord record = new DayRecord(1, 10, 2, 20, 3, 30, 100, 40);

        assertEquals(new DayRecord(7, 70, 2, 20, 3, 30, 100, 40), record.withKept(7, 70));
    }

    @Test
    void theEmptyRecordHasNoCountsAndNoMeasure() {
        assertEquals(new DayRecord(0, 0, 0, 0, 0, 0, -1, -1), DayRecord.EMPTY);
    }

    @Test
    void changesRecordSavesRemovalsAndMeasuresByDay() {
        DayChanges changes = new DayChanges();
        assertEquals(Map.of(), changes.days());

        changes.saved(D1, 5);
        assertFalse(changes.isEmpty());
        changes.removed(D2, D1, 5);
        changes.saved(D2, 3);
        changes.volume(D2, 100, 40);

        assertEquals(Map.of(
                        D1, new DayRecord(0, 0, 1, 5, 0, 0, -1, -1),
                        D2, new DayRecord(1, 3, 0, 0, 1, 5, 100, 40)),
                changes.days());
    }
}
