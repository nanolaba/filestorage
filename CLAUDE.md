# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

`com.nanolaba:filestorage` is a small Java 8 library: a blob store keyed by `Long` id behind the `IStorage` interface, with a plain file-system implementation, an in-memory one and a gzip-compressing decorator. It is published as a jar to GitHub Packages (`https://maven.pkg.github.com/nanolaba/mvn-repo`, server id `github` in `~/.m2/settings.xml`).

## Build and test

Maven, no wrapper. On this machine `mvn` is not on `PATH`; use the one bundled with IntelliJ:
`"/c/Program Files/JetBrains/IntelliJ IDEA 2026.2.3/plugins/maven-plugin/lib/maven3/bin/mvn"`.

```
mvn test                                         # all tests: slow, see below
mvn test -Dtest=GzipProxyStorageFailureTest      # one test class
mvn test -Dtest=FileStorageTest#saveTest         # one test method
mvn package                                      # jar + sources jar in target/
mvn deploy                                       # publish to GitHub Packages
```

- `maven-clean-plugin` is bound to the `initialize` phase: every build wipes `target/` first, including earlier surefire reports.
- `AbstractStorageTest.hugeFileTest` writes and reads back a ~2.5 GB random temp file, and it runs once for every `AbstractStorageTest` subclass (five of them). Run a full `mvn test` only when you need it; for a change in one place run the relevant class with `-Dtest`.
- The storage tests create their storage directories (`filestorage`, `fileSizeStorage`) relative to the working directory and delete them in `@After`. `PlainToGzipConverterTest` uses the absolute path `/opt/test/filestorage` (on Windows, on the root of the current drive) and does not clean it up.
- `commons-lang3`, `commons-io` and `commons-compress` are `provided`: the application using the library supplies them. Keep new dependencies out of compile scope unless the consumers are meant to get them.

## Architecture

`IStorage` (`save`, `read`, `readAsStream`, `delete`, `size`, `isExists`, `rebuild`, `getStorageInfo`) is the whole contract. `StorageException` is the only checked exception and carries the `fileId`. The implementations are configured as beans: setters, then `init()`. `init()` is not part of the interface; `FileStorage` does not work without it.

- **`plain.FileStorage`**: one file per id. The decimal id is split into chunks of `maxSubdirNameLength` (3) characters: every chunk except the last becomes a directory, the last one the file name with extension `datafileExtension` (`dt`). Id `1234567` is `<root>/123/456/7.dt`. Saving an existing id deletes it first. File count and total size are kept in `<root>/info.properties` (`FileStorageInfo`), rewritten on every save and delete; `rebuild()` recounts them by walking the tree.
- **`memory.MemoryStorage`**: a `HashMap<Long, byte[]>`, not thread-safe; the tests use it as a backend for `GzipProxyStorage`.
- **`gzip.GzipProxyStorage`**: a decorator around `originalStorage` that stores gzip. `save()` runs two threads joined by a `PipedOutputStream`/`PipedInputStream`: one compresses the input into the pipe, the other calls `originalStorage.save()` on the other end. A failure in either thread fails `save()`; when only the input failed, the truncated gzip is deleted from the original storage. `size()` returns the *uncompressed* size. It comes from the optional `filesizeStorage`, a second `IStorage` that holds the size as decimal text under the same id; without one, `size()` decompresses the whole file. `getStorageInfo()` delegates to the original storage, so its totals are compressed sizes.
- **`util.PlainToGzipConverter`**: an offline migration that gzips every `.dt` file under a root into `.gz` and deletes the original. Afterwards the same root is read as `GzipProxyStorage` over a `FileStorage` with `datafileExtension = "gz"`, followed by `rebuild()` (see `PlainToGzipConverterTest`).
- **`berkeleydb.BerkeleyDbStorage`**: entirely commented out, as is its `com.sleepycat:je` dependency in `pom.xml`.

Tests: `AbstractStorageTest<T>` holds the contract tests. A new `IStorage` implementation gets them by subclassing it and implementing `createStorage()`.

## Repository conventions

- There is no `.gitignore`: `target/`, `.idea/` and `.clover/` are untracked and must not be committed. Commit by explicit paths.
- Commit messages are in English: a subject line, then a body that explains why. A release commit bumps `<version>` in `pom.xml` and puts the version in front of the subject (`0.1.7: GzipProxyStorage stores the original file size`).
