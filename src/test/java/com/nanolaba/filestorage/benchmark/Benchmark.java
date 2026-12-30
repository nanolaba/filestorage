package com.nanolaba.filestorage.benchmark;

import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.gzip.GzipProxyStorage;
import com.nanolaba.filestorage.memory.MemoryStorage;
import com.nanolaba.filestorage.plain.FileStorage;
import com.nanolaba.filestorage.plain.PackStorage;
import com.nanolaba.filestorage.plain.RecordStorage;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

/**
 * Measures the numbers that the README quotes, and prints them as the tables of RESULTS.md beside this class. It is not
 * a test: run it on a quiet machine with {@code mvn -P benchmark test-compile exec:exec}. The arguments, all optional:
 * a directory on the disk to measure (a new directory is made in it and deleted in the end), the number of the files
 * and the seconds for each measurement of saves that are forced to the disk.
 */
public class Benchmark {

    private static final int MB = 1024 * 1024;
    private static final long FIRST_ID = 1_000_000;

    private final Path root;
    private final int files;
    private final int syncSeconds;

    private Benchmark(Path root, int files, int syncSeconds) {
        this.root = root;
        this.files = files;
        this.syncSeconds = syncSeconds;
    }

    public static void main(String[] args) throws Exception {
        // nothing but the tables in the output
        System.setProperty("nanolog.agent", "off");
        System.setProperty("nanolog.level.com.nanolaba.filestorage", "WARN");
        Path parent = Path.of(args.length > 0 ? args[0] : "target");
        int files = args.length > 1 ? Integer.parseInt(args[1]) : 100_000;
        int syncSeconds = args.length > 2 ? Integer.parseInt(args[2]) : 2;
        Path root = Files.createTempDirectory(Files.createDirectories(parent), "benchmark");
        try {
            Benchmark benchmark = new Benchmark(root, files, syncSeconds);
            benchmark.environment();
            benchmark.incompressible();
            benchmark.levels();
            benchmark.smallValues();
            benchmark.smallFiles();
            benchmark.forcedSaves();
        } finally {
            deleteTree(root);
        }
    }

    private void environment() throws IOException {
        print("%s %s, %s, %d processors, Java %s (%s), %s",
                System.getProperty("os.name"), System.getProperty("os.version"), System.getProperty("os.arch"),
                Runtime.getRuntime().availableProcessors(), System.getProperty("java.runtime.version"),
                System.getProperty("java.vm.name"), Files.getFileStore(root).type());
    }

    /**
     * Compression and hashing alone, without a disk.
     */
    private void incompressible() throws Exception {
        byte[] random = new byte[64 * MB];
        new Random(1).nextBytes(random);
        print("%n## 64 MB of random bytes%n%n| | Time, ms | Stored, bytes |%n|---|---:|---:|");
        print("| only the SHA-256 | %.0f | |", median(9, () -> (long) sha256().digest(random).length));
        for (boolean skip : new boolean[]{true, false}) {
            AtomicLong stored = new AtomicLong();
            GzipProxyStorage storage = gzip(-1, skip, stored);
            double ms = median(skip ? 9 : 3, () -> save(storage, random));
            print("| `skipIncompressible` = `%s` | %.0f | %,d |", skip, ms, stored.get());
        }
    }

    private void levels() throws Exception {
        byte[] text = sources(8 * MB);
        print("%n## 8 MB of text, the sources of this project%n%n| Level | Time, ms | Stored, bytes |%n|---|---:|---:|");
        for (int level : new int[]{1, 6, 9}) {
            AtomicLong stored = new AtomicLong();
            GzipProxyStorage storage = gzip(level, true, stored);
            double ms = median(3, () -> save(storage, text));
            print("| %d | %.0f | %,d |", level, ms, stored.get());
        }
    }

    private void smallValues() throws Exception {
        print("%n## %,d values of up to 7 bytes, ids from %,d%n", files, FIRST_ID);
        spaceHeader();
        Content value = (id, random) -> Integer.toString(random.nextInt(10_000_000)).getBytes(StandardCharsets.US_ASCII);

        Path plain = root.resolve("values-files");
        FileStorage fileStorage = fileStorage(plain, false);
        fill(fileStorage, value);
        space("`FileStorage`", plain, fileStorage);

        Path records = root.resolve("values-records");
        RecordStorage recordStorage = new RecordStorage();
        recordStorage.setRootDirectory(records.toString());
        recordStorage.setSyncOnSave(false);
        recordStorage.init();
        fill(recordStorage, value);
        space("`RecordStorage`", records, recordStorage);
    }

    private void smallFiles() throws Exception {
        print("%n## %,d files of 2 to 6 KB, ids from %,d%n", files, FIRST_ID);
        spaceHeader();
        Content content = (id, random) -> {
            byte[] bytes = new byte[2048 + random.nextInt(4097)];
            random.nextBytes(bytes);
            return bytes;
        };

        Path plain = root.resolve("files");
        FileStorage fileStorage = fileStorage(plain, false);
        fill(fileStorage, content);
        space("`FileStorage`", plain, fileStorage);

        Path packs = root.resolve("packs");
        try (PackStorage packStorage = packStorage(packs, false)) {
            fill(packStorage, content);
            space("`PackStorage`", packs, packStorage);
        }
    }

    /**
     * Saves with {@code syncOnSave}, as many as fit into the time. The storages take turns, so that a change of the
     * speed of the disk hits both.
     */
    private void forcedSaves() throws Exception {
        print("%n## Saves of 3 KB with `syncOnSave`, per second%n%n| Storage | 1 thread | 8 threads |%n|---|---:|---:|");
        FileStorage fileStorage = fileStorage(root.resolve("sync-files"), true);
        try (PackStorage packStorage = packStorage(root.resolve("sync-packs"), true)) {
            IStorage[] storages = {fileStorage, packStorage};
            int[] threads = {1, 8};
            double[][] perSecond = new double[2][2];
            AtomicLong ids = new AtomicLong(FIRST_ID);
            for (int round = 0; round < 3; round++) {
                for (int t = 0; t < threads.length; t++) {
                    for (int s = 0; s < storages.length; s++) {
                        double saves = savesPerSecond(storages[s], threads[t], ids);
                        // the first round only warms up
                        perSecond[s][t] += round == 0 ? 0 : saves / 2;
                    }
                }
            }
            print("| `FileStorage` | %,.0f | %,.0f |", perSecond[0][0], perSecond[0][1]);
            print("| `PackStorage` | %,.0f | %,.0f |", perSecond[1][0], perSecond[1][1]);
        }
    }

    private double savesPerSecond(IStorage storage, int threads, AtomicLong ids) throws Exception {
        byte[] content = new byte[3 * 1024];
        new Random(2).nextBytes(content);
        long start = System.nanoTime();
        long end = start + syncSeconds * 1_000_000_000L;
        long saves = inThreads(threads, thread -> {
            long count = 0;
            while (System.nanoTime() < end) {
                storage.save(ids.getAndIncrement(), new ByteArrayInputStream(content));
                count++;
            }
            return count;
        });
        return saves * 1e9 / (System.nanoTime() - start);
    }

    private void fill(IStorage storage, Content content) throws Exception {
        int threads = 8;
        inThreads(threads, thread -> {
            Random random = new Random(thread);
            for (long id = FIRST_ID + thread; id < FIRST_ID + files; id += threads) {
                storage.save(id, new ByteArrayInputStream(content.of(id, random)));
            }
            return 0L;
        });
    }

    private static long inThreads(int threads, Work work) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<Long>> results = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                int thread = i;
                results.add(pool.submit(() -> work.run(thread)));
            }
            long sum = 0;
            for (Future<Long> result : results) {
                sum += result.get();
            }
            return sum;
        } finally {
            pool.shutdown();
        }
    }

    private static void spaceHeader() {
        print("| Storage | Files | Directories | On the disk, MB | Listing all ids, ms |%n|---|---:|---:|---:|---:|");
    }

    private void space(String name, Path directory, IStorage storage) throws Exception {
        double ms = median(3, () -> {
            long[] ids = new long[1];
            storage.forEachId(id -> ids[0]++);
            if (ids[0] != files) {
                throw new IllegalStateException(ids[0] + " ids instead of " + files);
            }
            return ids[0];
        });
        int[] count = new int[2];
        Files.walkFileTree(directory, new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attributes) {
                count[1]++;
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attributes) {
                count[0]++;
                return FileVisitResult.CONTINUE;
            }
        });
        print("| %s | %,d | %,d | %s | %.0f |", name, count[0], count[1], onDisk(directory), ms);
    }

    /**
     * The blocks that the files and directories take, which Java can't tell and Windows has no {@code du} for.
     */
    private static String onDisk(Path directory) throws Exception {
        if (System.getProperty("os.name").startsWith("Windows")) {
            return "not measured";
        }
        Process du = new ProcessBuilder("du", "-sk", directory.toString())
                .redirectError(ProcessBuilder.Redirect.INHERIT).start();
        String out = new String(du.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        if (du.waitFor() != 0) {
            throw new IOException("du failed");
        }
        return String.format(Locale.ROOT, "%,.1f", Long.parseLong(out.split("\\s")[0]) / 1024.0);
    }

    /**
     * A gzip storage over one that reads the stream to its end, keeps nothing and tells how long it was.
     */
    private static GzipProxyStorage gzip(int level, boolean skipIncompressible, AtomicLong stored) {
        GzipProxyStorage storage = new GzipProxyStorage();
        storage.setOriginalStorage(new MemoryStorage() {
            @Override
            public SaveResult save(Long id, InputStream in) throws StorageException {
                try (in) {
                    long bytes = in.transferTo(OutputStream.nullOutputStream());
                    stored.set(bytes);
                    return new SaveResult(bytes);
                } catch (IOException e) {
                    throw new StorageException(e, id);
                }
            }
        });
        storage.setCompressionLevel(level);
        storage.setSkipIncompressible(skipIncompressible);
        storage.init();
        return storage;
    }

    private static FileStorage fileStorage(Path directory, boolean sync) throws StorageException {
        FileStorage storage = new FileStorage();
        storage.setRootDirectory(directory.toString());
        storage.setSyncOnSave(sync);
        storage.init();
        return storage;
    }

    private static PackStorage packStorage(Path directory, boolean sync) throws StorageException {
        PackStorage storage = new PackStorage();
        storage.setRootDirectory(directory.toString());
        storage.setSyncOnSave(sync);
        storage.init();
        return storage;
    }

    private static long save(IStorage storage, byte[] content) throws StorageException {
        return storage.save(1L, new ByteArrayInputStream(content)).getBytesSaved();
    }

    /**
     * The Java sources of the project one after another, repeated up to the size. They take more than the window of
     * 32 KB in which gzip looks for repetitions, so the repeating does not help it.
     */
    private static byte[] sources(int size) throws IOException {
        ByteArrayOutputStream once = new ByteArrayOutputStream();
        try (Stream<Path> tree = Files.walk(Path.of("src", "main", "java"))) {
            for (Path file : tree.filter(path -> path.toString().endsWith(".java")).sorted().toList()) {
                once.write(Files.readAllBytes(file));
            }
        }
        byte[] text = once.toByteArray();
        byte[] result = new byte[size];
        for (int at = 0; at < size; at += text.length) {
            System.arraycopy(text, 0, result, at, Math.min(text.length, size - at));
        }
        return result;
    }

    private static MessageDigest sha256() throws NoSuchAlgorithmException {
        return MessageDigest.getInstance("SHA-256");
    }

    /**
     * The median of some runs, in milliseconds, after two that are not counted.
     */
    private static double median(int runs, Callable<Long> action) throws Exception {
        double[] ms = new double[runs];
        for (int i = -2; i < runs; i++) {
            long start = System.nanoTime();
            action.call();
            if (i >= 0) {
                ms[i] = (System.nanoTime() - start) / 1e6;
            }
        }
        Arrays.sort(ms);
        return ms[runs / 2];
    }

    private static void deleteTree(Path directory) throws IOException {
        Files.walkFileTree(directory, new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attributes) throws IOException {
                Files.delete(file);
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult postVisitDirectory(Path dir, IOException e) throws IOException {
                Files.delete(dir);
                return FileVisitResult.CONTINUE;
            }
        });
    }

    private static void print(String format, Object... args) {
        System.out.println(String.format(Locale.ROOT, format, args));
    }

    private interface Content {
        byte[] of(long id, Random random);
    }

    private interface Work {
        long run(int thread) throws Exception;
    }
}
