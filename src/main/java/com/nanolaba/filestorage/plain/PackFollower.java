package com.nanolaba.filestorage.plain;

import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;

/**
 * The index of a reader of a live pack log. Only the last segment can grow and only its last entry can be
 * withdrawn. A compaction can take away any older segment, even one whose delete the reader never saw.
 */
final class PackFollower {

    private final Path root;
    private final PackDisk disk;
    private View view;

    PackFollower(Path root, PackDisk disk) throws IOException {
        this.root = root;
        this.disk = disk;
        refresh();
    }

    /**
     * List first. If a successor is there, the writer has finished the current segment and we can read it to
     * the end. Otherwise we must come back to this segment, even if the writer moves on in the meantime.
     */
    synchronized PackContents refresh() throws IOException {
        for (int attempt = 0; ; attempt++) {
            Set<Path> files = Set.copyOf(disk.list(root));
            try {
                View next = view;
                // Never resume a partially applied scan after an I/O failure.
                view = null;
                if (next == null || !files.containsAll(next.files) || !next.follow(files)) {
                    next = new View(disk);
                    next.follow(files);
                }
                view = next;
                return next.contents;
            } catch (NoSuchFileException e) {
                // A compaction between listing and opening a segment, or while looking up a commit.
                if (attempt == 2) {
                    throw e;
                }
            }
        }
    }

    private static final class View {

        private final PackContents contents;
        private Set<Path> files = Set.of();
        private PackSegment last;
        private PackSegment.Tail tail;

        View(PackDisk disk) {
            contents = new PackContents(disk);
        }

        /**
         * False if the last entry changed. Replaying this segment alone cannot restore a file from an older one.
         */
        boolean follow(Set<Path> listed) throws IOException {
            if (last != null) {
                List<PackEntry> added = tail.next(listed.size() != files.size());
                if (added == null) {
                    return false;
                }
                contents.apply(last, added);
            }
            for (Path file : listed) {
                if (!files.contains(file)) {
                    PackSegment segment = PackSegment.open(file);
                    contents.segments.put(segment.number(), segment);
                }
            }
            // A listing during a rollover may have missed a segment. If it belongs before one we already
            // applied, replay in order so that the last version of each file still wins.
            var newer = contents.segments.tailMap(last == null ? 0 : last.number(), false).values();
            if (newer.size() != listed.size() - files.size()) {
                return false;
            }
            for (PackSegment segment : newer) {
                if (segment.number() == contents.segments.lastKey()) {
                    last = segment;
                    tail = segment.new Tail();
                    contents.apply(segment, tail.next(false));
                } else {
                    contents.load(segment);
                }
            }
            files = listed;
            return true;
        }
    }
}
