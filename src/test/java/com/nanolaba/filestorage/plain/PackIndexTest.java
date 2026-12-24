package com.nanolaba.filestorage.plain;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * The places of the files of a {@link PackStorage} in memory.
 */
class PackIndexTest {

    private final PackIndex index = new PackIndex();

    @Test
    void aNewIndexIsEmpty() {
        assertNull(index.get(0L));
        assertNull(index.get(1L));
        assertEquals(0, index.size());
        assertEquals(0L, index.bytes());
        assertArrayEquals(new long[0], index.ids());
    }

    @Test
    void aPlaceIsFoundByItsId() {
        index.put(0L, new PackLocation(1, 24, 100));
        index.put(Long.MIN_VALUE, new PackLocation(2, 64, 0));

        assertEquals(new PackLocation(1, 24, 100), index.get(0L));
        assertEquals(new PackLocation(2, 64, 0), index.get(Long.MIN_VALUE));
        assertNull(index.get(1L));
        assertEquals(2, index.size());
        assertEquals(100L, index.bytes());
    }

    @Test
    void aNewPlaceReplacesTheOldOne() {
        index.put(7L, new PackLocation(1, 24, 100));
        index.put(7L, new PackLocation(3, 48, 30));

        assertEquals(new PackLocation(3, 48, 30), index.get(7L));
        assertEquals(1, index.size());
        assertEquals(30L, index.bytes());
    }

    @Test
    void aRemovedPlaceIsGone() {
        index.put(7L, new PackLocation(1, 24, 100));
        index.put(8L, new PackLocation(1, 200, 5));

        index.remove(7L);
        index.remove(9L);

        assertNull(index.get(7L));
        assertEquals(new PackLocation(1, 200, 5), index.get(8L));
        assertEquals(1, index.size());
        assertEquals(5L, index.bytes());
        assertArrayEquals(new long[]{8L}, index.ids());
    }

    /**
     * It is full at two thirds and doubles then: 20 bytes for a slot are 30 to 60 for a file.
     */
    @Test
    void theArraysDoubleAtTwoThirds() {
        assertEquals(1024, index.capacity());
        for (long id = 0; id < 682; id++) {
            index.put(id, new PackLocation(1, 24, 1));
        }
        assertEquals(1024, index.capacity());

        index.put(681L, new PackLocation(2, 24, 1));
        assertEquals(1024, index.capacity(), "a replaced place needs no room");

        index.put(682L, new PackLocation(1, 24, 1));
        assertEquals(2048, index.capacity());
        assertEquals(new PackLocation(2, 24, 1), index.get(681L));
        assertEquals(683, index.size());
        assertEquals(683L, index.bytes());
    }

    /**
     * The sizes add up to more than an int holds.
     */
    @Test
    void theBytesOfLargeFilesAddUp() {
        for (long id = 1; id <= 3; id++) {
            index.put(id, new PackLocation(1, 24, 1_000_000_000));
        }
        assertEquals(3_000_000_000L, index.bytes());
    }

    /**
     * Ids of a sequence, multiples of a large number and random ones, put, replaced and removed in any order, against a
     * HashMap. Removing moves other places, and only a crowded index shows a mistake there.
     */
    @Test
    void itHoldsWhatAMapHolds() {
        for (long step : new long[]{1, 1L << 32, 0x9E3779B97F4A7C15L}) {
            PackIndex crowded = new PackIndex();
            Map<Long, PackLocation> expected = new HashMap<>();
            Random random = new Random(step);
            for (int i = 0; i < 60_000; i++) {
                long id = (random.nextInt(1200) - 600) * step;
                if (random.nextInt(5) < 2) {
                    crowded.remove(id);
                    expected.remove(id);
                } else {
                    PackLocation place = new PackLocation(1 + random.nextInt(9), random.nextInt(1000), random.nextInt(99));
                    crowded.put(id, place);
                    expected.put(id, place);
                }
                assertEquals(expected.get(id), crowded.get(id));
            }

            for (long i = -600; i < 600; i++) {
                assertEquals(expected.get(i * step), crowded.get(i * step));
            }
            long[] ids = crowded.ids();
            Arrays.sort(ids);
            assertArrayEquals(expected.keySet().stream().mapToLong(Long::longValue).sorted().toArray(), ids);
            assertEquals(expected.size(), crowded.size());
            assertEquals(expected.values().stream().mapToLong(PackLocation::length).sum(), crowded.bytes());
            Map<Long, PackLocation> visited = new HashMap<>();
            crowded.forEach(visited::put);
            assertEquals(expected, visited);
        }
    }

    /**
     * Ids that fall into one place of the arrays would make every look a walk through all of them.
     */
    @Test
    void manyFilesAreFoundQuickly() {
        int files = 300_000;
        for (long id = 1; id <= files; id++) {
            index.put(id << 20, new PackLocation(1, 24, 1));
        }
        for (long id = 1; id <= files; id++) {
            assertEquals(1, index.get(id << 20).segment());
        }
        assertEquals(files, index.size());
    }
}
