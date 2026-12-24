package com.nanolaba.filestorage.plain;

/**
 * The places of all files of a {@link PackStorage}: a hash table on arrays of numbers, 20 bytes for a slot, where a map
 * of objects would take about 100 bytes for a file. A place that is taken pushes a file to the next free one.
 */
final class PackIndex {

    private long[] ids;
    /** Zero is a free slot: the segments are numbered from 1. */
    private int[] segments;
    private int[] offsets;
    private int[] lengths;
    private int size;
    private long bytes;

    PackIndex() {
        allocate(1024);
    }

    /**
     * What to do with every file.
     */
    interface Action {
        void accept(long id, PackLocation location);
    }

    private void allocate(int capacity) {
        ids = new long[capacity];
        segments = new int[capacity];
        offsets = new int[capacity];
        lengths = new int[capacity];
    }

    /**
     * The slot of the id, or the free one where it belongs.
     */
    private int slot(long id) {
        int slot = home(id);
        while (segments[slot] != 0 && ids[slot] != id) {
            slot = next(slot);
        }
        return slot;
    }

    /**
     * The upper bits of a product with the golden ratio, which spreads ids that differ by a power of two as well.
     */
    private int home(long id) {
        return (int) (id * 0x9E3779B97F4A7C15L >>> Long.numberOfLeadingZeros(ids.length) + 1);
    }

    private int next(int slot) {
        return slot + 1 & ids.length - 1;
    }

    private void set(int slot, long id, int segment, int offset, int length) {
        ids[slot] = id;
        segments[slot] = segment;
        offsets[slot] = offset;
        lengths[slot] = length;
    }

    /**
     * The place of the file, or {@code null} if there is none.
     */
    synchronized PackLocation get(long id) {
        return location(slot(id));
    }

    private PackLocation location(int slot) {
        return segments[slot] == 0 ? null : new PackLocation(segments[slot], offsets[slot], lengths[slot]);
    }

    synchronized void put(long id, PackLocation location) {
        int slot = slot(id);
        if (segments[slot] == 0) {
            if (size >= ids.length / 3 * 2) {
                grow();
                slot = slot(id);
            }
            size++;
        } else {
            bytes -= lengths[slot];
        }
        set(slot, id, location.segment(), location.offset(), location.length());
        bytes += location.length();
    }

    private void grow() {
        long[] oldIds = ids;
        int[] oldSegments = segments;
        int[] oldOffsets = offsets;
        int[] oldLengths = lengths;
        allocate(2 * ids.length);
        for (int i = 0; i < oldIds.length; i++) {
            if (oldSegments[i] != 0) {
                set(slot(oldIds[i]), oldIds[i], oldSegments[i], oldOffsets[i], oldLengths[i]);
            }
        }
    }

    synchronized void remove(long id) {
        int hole = slot(id);
        if (segments[hole] == 0) {
            return;
        }
        size--;
        bytes -= lengths[hole];
        // What was pushed past the hole moves back, or it would not be found any more.
        for (int i = next(hole); segments[i] != 0; i = next(i)) {
            int mask = ids.length - 1;
            if ((i - home(ids[i]) & mask) >= (i - hole & mask)) {
                set(hole, ids[i], segments[i], offsets[i], lengths[i]);
                hole = i;
            }
        }
        segments[hole] = 0;
    }

    synchronized int size() {
        return size;
    }

    /**
     * The size of all files.
     */
    synchronized long bytes() {
        return bytes;
    }

    int capacity() {
        return ids.length;
    }

    /**
     * The ids of all files, in no particular order.
     */
    synchronized long[] ids() {
        long[] result = new long[size];
        int count = 0;
        for (int i = 0; i < ids.length; i++) {
            if (segments[i] != 0) {
                result[count++] = ids[i];
            }
        }
        return result;
    }

    /**
     * Calls the action with every file; the index waits meanwhile.
     */
    synchronized void forEach(Action action) {
        for (int i = 0; i < ids.length; i++) {
            if (segments[i] != 0) {
                action.accept(ids[i], location(i));
            }
        }
    }
}
