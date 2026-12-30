<!--@nrg.languages=en-->
<!--@nrg.fileNamePattern=<base>.txt-->
<!--@nrg.noHeader=true-->
<!--@repo=${pom.scm.url}-->
<!--@raw=https://raw.githubusercontent.com/nanolaba/filestorage/master-->
<!--@stableVersion=${pom.properties.filestorage.stableVersion}-->
<!--nrg.ignore.begin-->
This template generates llms.txt (https://llmstxt.org): edit it here and run `mvn compile`; llms.txt itself carries no
header comment because the format starts with the project name.
<!--nrg.ignore.end-->
# FileStorage

> Java 17+ library (`${pom.groupId}:${pom.artifactId}`, latest release ${stableVersion}) that keeps files by a `Long` id behind one interface, `IStorage`: `FileStorage` on disk (one file per id, `<root>/123/456/7.dt` for id 1234567), `MemoryStorage` in memory, `GzipProxyStorage` compressing over another storage, `EncryptedProxyStorage` encrypting over another storage (AES-256-GCM), `RecordStorage` for tiny values (fixed-size records in a few files), `PackStorage` for many small files and `ReadOnlyPackStorage` to read them in another process (neither released yet), `JdbcStorage` for small files in a table of a database (not released yet either), `DeduplicatingStorage` storing equal files once, `FallbackStorage` to move a running application from one storage to another, `ReadOnlyFileStorage` for a root another application writes. Atomic saves, staged saves for database transactions, SHA-256 of every save, statistics by day.

Rules for code that uses it:

1. Configure a storage with its setters, then call `init()` once before use (Spring: `init-method="init"`); `GzipProxyStorage` needs `setOriginalStorage(...)` before `init()`.
2. A `FileStorage` with `setTrackStatistics(true)` runs threads: `close()` it (try-with-resources, or let Spring close the `AutoCloseable` bean). Without statistics `close()` is optional.
3. `save(id, in)` closes the input and replaces the file; on failure the previous version stays. It returns `SaveResult` with `getBytesSaved()` and `getSha256()` of the input.
4. For content you produce, use `write(id, out -> ...)` instead of a pipe or a byte array. For a file that must follow a database transaction, `try (StagedSave s = storage.stage(id, in)) { ...insert...; connection.commit(); s.commit(); }`. In a Spring `@Transactional(rollbackFor = StorageException.class)` method, stage the file, then register a `TransactionSynchronization` that calls `commit()` in `afterCommit()` and `close()` in `afterCompletion()`.
5. A missing file: `readAsStream`/`read` throw `StorageFileNotFoundException` (a `StorageException`), `size()` returns 0, `delete()` does nothing. A `null` id throws `NullPointerException`. Catch `StorageFileNotFoundException` instead of calling `isExists()` first.
6. `readAsStream(id)` returns a stream the caller closes; `read(id, out)` leaves `out` open.
7. `GzipProxyStorage.size()` is the uncompressed size; its `getStorageInfo()` totals are compressed bytes. Since 1.1 `size()` reads it from the end of the stored file; before 1.1, and for files of about 4 MB and more saved then, it decompresses unless you set a `filesizeStorage` (a `FileStorage` with extension `size`, e.g. in `<root>/filesizes`).
8. Do not change `datafileExtension` or `maxSubdirNameLength` of an existing root: `init()` refuses a root whose `storage.properties` says otherwise.
9. For a small value per id, such as a hash, use `RecordStorage`: `recordSize` 32 holds up to 27 bytes, at most 256 holds 251; longer content is a `StorageException`. Ids should be mostly consecutive. A damaged record throws `StorageFileDamagedException`.
10. To change the storage of a running application, use `FallbackStorage` with `setPrimary(new)`, `setPrevious(old)` (both initialized, different roots), `init()`, and run `migrate()` in a background thread; only one process may write meanwhile. When it returns normally, switch to the new storage alone.
11. To encrypt the files, put an `EncryptedProxyStorage` (`setOriginalStorage`, `setKey` with 32 random bytes in Base64, `init()`) under the `GzipProxyStorage`, not over it. Read a stream to its end before trusting the content: a damaged file can fail late with an `IOException`. Change the key with `setKey(new)`, `setPreviousKeys(List.of(old))`, `init()` and `reencrypt()`.
12. For many equal files use `DeduplicatingStorage` (`setRootDirectory`, `init()`) and call `rebuild()` every night: it deletes the contents no file refers to; `delete()` and a replacing `save()` don't free space. Only one instance in one process may write to its root. `<root>/references` must be backed up. It works under a `GzipProxyStorage`, not under an `EncryptedProxyStorage`.
13. `PackStorage` is not released yet: ${stableVersion} does not have it, so do not use it in code that depends on a release. From the version under development on, it is for very many small files (up to 1 MB): `setRootDirectory`, `setLargeStorage(fileStorage)` for longer content (without it longer content is a `StorageException`), `init()`, and `close()` at the end. Only one `PackStorage` can open a root. Call `rebuild()` every night: it gives back the space of deleted and replaced files. Do not back up the root while `rebuild()` runs. `PackExport` takes files out of a backup. Other processes can use `ReadOnlyPackStorage` (also unreleased) on the same machine. Call `setRootDirectory` with the same root, `setLargeStorage` with a read-only view of the writer's `largeStorage` if it uses one, then `init()`. It follows the log before each read without locking the root or writing to it.
14. `JdbcStorage` is not released yet either. From the version under development on, it keeps small files (`maxFileSize`, 10 MB by default) as rows of a table you create: `id bigint primary key, file_size bigint not null, saved timestamp not null, content bytea not null` (`blob` in H2). `setDataSource`, `setTable`, `init()`. A connection with autocommit off is refused until you say what it means: `setOpenTransaction(OpenTransaction.JOIN)` for a `DataSource` that gives the connection of the current transaction (Spring's `TransactionAwareDataSourceProxy`), `COMMIT` for a pool with autocommit off. With `JOIN` call `save()` inside the transaction, never `stage()` with a commit in `afterCommit()`: that file can be lost.
15. In tests use `MemoryStorage` or a `FileStorage` in a JUnit `@TempDir`.
16. Logging goes through Nanolog. The library's `DEBUG` lines are off by default (its jar ships `META-INF/nanolog/levels.properties`, read by Nanolog 1.4.2+); `nanolog.level.com.nanolaba.filestorage=DEBUG` turns them on. Route the lines to SLF4J with `nanolog.logger=com.nanolaba.logging.Slf4jLogger`; the levels are then those of the SLF4J backend.

## Docs

- [README](${repo}#readme): full documentation, with every setting
- [Russian README](${repo}/blob/master/README.ru.md)
- [Javadoc](https://javadoc.io/doc/${pom.groupId}/${pom.artifactId})
- [Examples](${repo}/tree/master/src/test/java/com/nanolaba/filestorage/examples): the code of the README, compiled and run by the tests
