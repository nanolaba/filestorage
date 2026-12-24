package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileDamagedException;

import java.io.IOException;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.concurrent.ConcurrentSkipListMap;

/**
 * The segments of a {@link PackStorage} and the files in them. It only reads.
 */
final class PackContents {

    private final PackDisk disk;
    final PackIndex index = new PackIndex();
    final ConcurrentSkipListMap<Integer, PackSegment> segments = new ConcurrentSkipListMap<>();

    /**
     * Finds the segments in a root; {@link #load} them in their order then.
     */
    PackContents(Path root, PackDisk disk) throws IOException {
        this.disk = disk;
        for (PackSegment segment : PackSegment.all(root)) {
            segments.put(segment.number(), segment);
        }
    }

    /**
     * Reads the entries of a segment into the index: the last one about a file is what counts.
     */
    PackSegment.Entries load(PackSegment segment) throws IOException {
        PackSegment.Entries entries = segment.entries();
        for (PackEntry entry : entries.all()) {
            switch (entry.kind()) {
                case FILE -> index.put(entry.id(), entry.location(segment.number()));
                case DELETE -> index.remove(entry.id());
                case COMMIT -> commit(segment, entry);
                default -> {
                    // A staged file is none until its commit.
                }
            }
        }
        return entries;
    }

    /**
     * The content is in the same segment or in an older one. If that one is gone, the content was copied before, and the
     * copy comes later; if it ends too early, as in a copy made while the storage was in use, the older version stays.
     */
    private void commit(PackSegment segment, PackEntry entry) throws IOException {
        PackLocation target = entry.target();
        PackSegment holder = segments.get(target.segment());
        if (holder != null && (holder == segment
                || target.offset() + PackEntry.size(target.length()) <= Files.size(holder.file()))) {
            index.put(entry.id(), target);
        }
    }

    /**
     * The content of a file, or {@code null} if there is no such file.
     */
    byte[] read(long id) throws StorageException {
        PackLocation place = index.get(id);
        while (place != null) {
            try {
                return read(id, place);
            } catch (IOException e) {
                PackLocation failed = place;
                place = index.get(id);
                if (failed.equals(place)) {
                    throw new StorageException("Can't read file for id '" + id + "'", e, id);
                }
                // The file has been copied to another segment since, and this one deleted.
            }
        }
        return null;
    }

    /**
     * The content at this place.
     */
    byte[] read(long id, PackLocation place) throws IOException, StorageFileDamagedException {
        PackSegment segment = segments.get(place.segment());
        if (segment == null) {
            throw new NoSuchFileException("segment " + place.segment());
        }
        // What is beyond the end of the file stays zero, which the checksums find.
        byte[] bytes = new byte[PackEntry.HEADER_SIZE + place.length()];
        try (FileChannel file = disk.open(segment.file())) {
            Channels.newInputStream(file.position(place.offset())).readNBytes(bytes, 0, bytes.length);
        }
        PackEntry entry = PackEntry.decode(bytes, place.offset(), segment.salt());
        byte[] content = Arrays.copyOfRange(bytes, PackEntry.HEADER_SIZE, bytes.length);
        if (entry == null || entry.id() != id || !entry.isContent(content)) {
            throw new StorageFileDamagedException(id);
        }
        return content;
    }
}
