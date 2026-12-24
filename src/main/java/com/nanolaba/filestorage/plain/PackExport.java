package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileNotFoundException;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

/**
 * Takes files out of the segments of a {@link PackStorage} without opening the storage, say one file out of a backup. It
 * only reads the root, which may be on a disk mounted for reading only.
 * <p>
 * Use it on a copy of the root, or on a root that no application has open: it sees what was there when it was created,
 * and a file moved meanwhile by {@link PackStorage#rebuild()} can't be read any more. The files in the
 * {@link PackStorage#setLargeStorage storage of the larger files} are not in the segments and are not exported.
 * <p>
 * From the command line, all files or those with the ids given:
 * <pre>
 * java -cp filestorage.jar:nanolog.jar com.nanolaba.filestorage.plain.PackExport &lt;root&gt; &lt;target&gt; [id ...]
 * </pre>
 * A file is written to {@code <target>/<id>}, as the storage keeps it: under a
 * {@link com.nanolaba.filestorage.gzip.GzipProxyStorage} it is a gzip.
 */
public final class PackExport {

    private final PackContents contents;

    /**
     * Finds the files in a root.
     *
     * @param root the root directory of the {@link PackStorage}
     * @throws StorageException if there is no such storage, or it can't be read
     */
    public PackExport(Path root) throws StorageException {
        try {
            contents = new PackContents(root, new PackDisk());
            for (PackSegment segment : contents.segments.values()) {
                contents.load(segment);
            }
        } catch (IOException e) {
            throw new StorageException("Can't read the storage in " + root, e, null);
        }
        if (contents.segments.isEmpty()) {
            throw new StorageException("There is no PackStorage in " + root, null);
        }
    }

    /**
     * Writes a file to {@code <target>/<id>}.
     *
     * @param id     the id of the file
     * @param target the directory, created if it is missing
     * @throws StorageFileNotFoundException if there is no file with this id in the segments
     * @throws StorageException if the file is damaged or can't be read, or if it can't be written or is there already
     */
    public void export(Long id, Path target) throws StorageException {
        write(id, read(id), target);
    }

    private byte[] read(Long id) throws StorageException {
        byte[] content = contents.read(id);
        if (content == null) {
            throw new StorageFileNotFoundException(id);
        }
        return content;
    }

    private static void write(Long id, byte[] content, Path target) throws StorageException {
        Path file = target.resolve(id.toString());
        try {
            Files.createDirectories(target);
            Files.write(file, content, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
        } catch (IOException e) {
            throw new StorageException("Can't write the file " + id + " to " + file, e, id);
        }
    }

    /**
     * Writes every file to {@code <target>/<id>}. One that is damaged or can't be read is left out, and the others are
     * written; the first one that can't be written ends the export.
     *
     * @param target the directory, created if it is missing
     * @return the number of files written
     * @throws StorageException if a file can't be written or is there already, or, once all others are written, if some
     *                          could not be read: they are the suppressed exceptions
     */
    public long exportAll(Path target) throws StorageException {
        List<StorageException> failures = new ArrayList<>();
        long[] ids = contents.index.ids();
        for (long id : ids) {
            byte[] content;
            try {
                content = read(id);
            } catch (StorageException e) {
                failures.add(e);
                continue;
            }
            write(id, content, target);
        }
        if (!failures.isEmpty()) {
            StorageException e = new StorageException(failures.size() + " of " + ids.length + " files could not be "
                    + "exported, see the suppressed exceptions; the others are in " + target, null);
            failures.forEach(e::addSuppressed);
            throw e;
        }
        return ids.length;
    }

    /**
     * Exports the files of a storage from the command line.
     *
     * @param args the root of the storage, the target directory and the ids of the files; without ids all files
     * @throws StorageException if something can't be exported
     */
    public static void main(String[] args) throws StorageException {
        if (args.length < 2) {
            System.out.println("Usage: java -cp filestorage.jar:nanolog.jar " + PackExport.class.getName()
                    + " <root of the storage> <target directory> [id ...]");
            return;
        }
        PackExport export = new PackExport(Paths.get(args[0]));
        Path target = Paths.get(args[1]);
        long files = args.length - 2;
        if (files == 0) {
            files = export.exportAll(target);
        }
        for (int i = 2; i < args.length; i++) {
            export.export(Long.valueOf(args[i]), target);
        }
        System.out.println(files + " files exported to " + target);
    }
}
