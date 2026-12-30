<!--@nrg.languages=en,ru-->
<!--@nrg.defaultLanguage=en-->

<!--@name=**FileStorage**-->
<!--@stableVersion=${pom.properties.filestorage.stableVersion}-->
<!--@devVersion=${pom.version}-->
<!--@repo=${pom.scm.url}-->
<!--@javadoc=https://javadoc.io/doc/${pom.groupId}/${pom.artifactId}-->
<!--@examples=src/test/java/com/nanolaba/filestorage/examples-->
Maintainer note: the stable version is the filestorage.stableVersion property in pom.xml, bump it after every release. The development version is the project version. When PackStorage is released, remove the marks "not released yet" here and in llms.src.md.<!--nrg.ignore-->

${widget:languages}

${widget:badge(type='github-workflow', repo='nanolaba/filestorage', workflow='ci.yml', name='CI', alt='CI build status')}
${widget:badge(type='maven-central', coordinates='${pom.groupId}:${pom.artifactId}')}
${widget:badge(type='custom', label='javadoc', message='${stableVersion}', color='blue', url='${javadoc}/${stableVersion}', alt='API documentation on javadoc.io')}
${widget:badge(type='custom', label='java', message='${pom.properties.maven.compiler.release}+', color='blue', url='https://adoptium.net/', alt='Java 17 or newer')}
${widget:badge(type='custom', label='mutation coverage', message='100%25', color='brightgreen', url='https://pitest.org/', alt='Every mutant of pitest is killed')}
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/nanolaba/filestorage/badge)](https://scorecard.dev/viewer/?uri=github.com/nanolaba/filestorage)
${widget:badge(type='license', value='Apache-2.0', url='https://www.apache.org/licenses/LICENSE-2.0')}

# <picture><source media="(prefers-color-scheme: dark)" srcset="assets/logo-dark.svg"><img src="assets/logo.svg" alt="" height="40" align="absmiddle"></picture>&nbsp;${en:'FileStorage: a Java file storage library for attachments', ru:'FileStorage: Java-библиотека для хранения вложений'}

${name} is a small Java 17 library for the files your database refers to by a numeric id: attachments, scans,<!--en-->
generated documents. It keeps them on the local disk and takes care of what a plain `Files.copy` leaves to you:<!--en-->
a save never leaves a half-written file, a failed one keeps the previous version, and a staged one shows the file<!--en-->
only when you commit it, after the database transaction. Every save returns the SHA-256 of the content.<!--en-->
${name} — небольшая библиотека на Java 17 для файлов, на которые база данных ссылается по числовому id: вложений,<!--ru-->
сканов, сформированных документов. Она хранит их на локальном диске и берёт на себя то, что обычный `Files.copy`<!--ru-->
оставляет вам: сохранение никогда не оставляет недописанный файл, неудачное сохраняет прежнюю версию, а отложенное<!--ru-->
показывает файл только после вашего `commit()`, вслед за транзакцией базы. Каждое сохранение возвращает SHA-256 содержимого.<!--ru-->

Compression, encryption and deduplication are implementations of the same interface, `IStorage`, so the code that<!--en-->
saves and reads does not change. By default the files stay plain files: `<root>/123/456/7.dt` is the file with<!--en-->
id 1234567, which `cp`, `rsync` and a backup copy as they are, and a gzip storage keeps standard `.gz` files that `zcat` reads.<!--en-->
Сжатие, шифрование и дедупликация — реализации того же интерфейса `IStorage`, поэтому код, который сохраняет<!--ru-->
и читает, не меняется. По умолчанию файлы остаются обычными файлами: `<root>/123/456/7.dt` — это файл с id 1234567,<!--ru-->
который `cp`, `rsync` и резервное копирование переносят как есть, а gzip-хранилище держит стандартные файлы `.gz`, которые читает `zcat`.<!--ru-->

**${en:'Questions and feedback', ru:'Вопросы и отзывы'}:** [Discussions](${repo}/discussions) · **${en:'bugs', ru:'ошибки'}:** [Issues](${repo}/issues/new/choose) · ${en:'English or Russian', ru:'на русском или английском'}

## ${en:'Why FileStorage', ru:'Зачем нужен FileStorage'}

- **A save is all or nothing.** The file is written under a temporary name next to its target and renamed over it: a reader never sees a half-written file, and a failed save leaves the previous version. With `syncOnSave` (the default) the data is on the disk before the rename, so a power loss cannot leave an empty file under the name either.<!--en-->
- **Сохранение — всё или ничего.** Файл пишется под временным именем рядом с целевым и переименовывается поверх него: читатель никогда не видит недописанный файл, а неудачное сохранение оставляет прежнюю версию. С `syncOnSave` (по умолчанию) данные оказываются на диске до переименования, поэтому и отключение питания не оставит под этим именем пустой файл.<!--ru-->
- **Files that follow a transaction.** `stage()` writes a new version without showing it; `commit()` after the database commit makes it current, `discard()` after a rollback throws it away.<!--en-->
- **Файлы, которые следуют за транзакцией.** `stage()` записывает новую версию, не показывая её; `commit()` после коммита базы делает её текущей, `discard()` после отката выбрасывает.<!--ru-->
- **One interface, several storages.** Compressed, encrypted, with equal files stored once, or in memory for tests: code written against `IStorage` does not know which one it has. See [Which storage to use](#which-storage-to-use).<!--en-->
- **Один интерфейс, несколько хранилищ.** Со сжатием, с шифрованием, с одинаковыми файлами в одном экземпляре или в памяти для тестов: код, написанный для `IStorage`, не знает, какое из них ему досталось. См. [Какое хранилище выбрать](#какое-хранилище-выбрать).<!--ru-->
- **SHA-256 of every save**, computed as the input is read, without a second pass: keep it next to the id to check the file later.<!--en-->
- **SHA-256 каждого сохранения** считается по ходу чтения входного потока, без второго прохода: храните его рядом с id, чтобы потом проверить файл.<!--ru-->
- **Streams of any size.** Nothing is held in memory: a save copies through one buffer, and a test streams a file over 4 GB on request.<!--en-->
- **Потоки любого размера.** В памяти ничего не накапливается: сохранение копирует через один буфер, а тест по запросу прогоняет файл больше 4 ГБ.<!--ru-->
- **Compression that does not waste CPU.** A file whose first 64 KB do not compress, such as a JPEG or a ZIP, is stored without compressing: saving 64 MB of random bytes takes [about 50 ms instead of 1.5 s](${repo}/blob/master/src/test/java/com/nanolaba/filestorage/benchmark/RESULTS.md). The size before compression is read from the end of the stored file, so `size()` does not decompress.<!--en-->
- **Сжатие, которое не тратит процессор впустую.** Файл, первые 64 КБ которого не сжимаются, например JPEG или ZIP, сохраняется без сжатия: сохранение 64 МБ случайных байтов занимает [около 50 мс вместо 1,5 с](${repo}/blob/master/src/test/java/com/nanolaba/filestorage/benchmark/RESULTS.md). Размер до сжатия читается из конца сохранённого файла, поэтому `size()` ничего не распаковывает.<!--ru-->
- **Statistics by day.** Files and bytes added and removed per day, the totals and the free space of the volume, kept in CSV files next to the data; several instances and processes on one root add up, and a daily walk of the tree corrects what a crash lost.<!--en-->
- **Статистика по дням.** Сколько файлов и байтов добавлено и удалено за день, итоги и свободное место на томе — в CSV-файлах рядом с данными; несколько экземпляров и процессов над одним корнем складывают свои изменения, а ежедневный обход дерева исправляет то, что потерял сбой.<!--ru-->
- **A format you can roll back.** The directory layout and every file the storage writes stay readable by older versions, and a storage refuses a root that was set up with another layout instead of mixing two.<!--en-->
- **Формат, к которому можно откатиться.** Структура каталогов и все служебные файлы остаются читаемыми для старых версий, а хранилище отказывается открыть корень, настроенный под другую структуру, вместо того чтобы смешать две.<!--ru-->
- **Thread-safe, Java 17+, one small dependency:** [Nanolog](https://github.com/nanolaba/nanolog) for logging, which has no dependencies of its own. Every mutant of [pitest](https://pitest.org/) is killed by the tests, and the build fails if one survives.<!--en-->
- **Потокобезопасна, Java 17+, одна маленькая зависимость:** [Nanolog](https://github.com/nanolaba/nanolog) для логирования, у которого своих зависимостей нет. Тесты убивают каждого мутанта [pitest](https://pitest.org/), и сборка падает, если хоть один выжил.<!--ru-->

### ${en:'When it does not fit', ru:'Когда не подходит'}

- ${en:'The ids are not `Long`: UUIDs and strings are not supported.', ru:'Id — не `Long`: UUID и строки не поддерживаются.'}
- ${en:'The files have to be in S3 or another cloud: today they are on a disk of the server, in a database or in memory', ru:'Файлы должны лежать в S3 или другом облаке: сейчас они хранятся на диске сервера, в базе данных или в памяти'} ([#15](${repo}/issues/15)).
- ${en:'You need a range from the middle of a file, as for an HTTP `Range` request: a stream starts at the beginning, and only `readTail()` reads the end alone.', ru:'Нужен кусок из середины файла, как для HTTP-запроса с `Range`: поток читается с начала, и только `readTail()` читает отдельно конец.'}

${en:'How it compares with x-file-storage, Apache OpenDAL, Spring Content and others: [Related projects](#related-projects).', ru:'Чем она отличается от x-file-storage, Apache OpenDAL, Spring Content и других: [Похожие проекты](#похожие-проекты).'}

${widget:tableOfContents(title = "${en:'Table of contents', ru:'Содержание'}", ordered = "true", numbering-style = "dotted")}

## ${en:'Installation', ru:'Установка'}

${en:'The latest stable version is', ru:'Последняя стабильная версия —'} **${stableVersion}**${widget:if(cond='endsWith(${devVersion}, -SNAPSHOT)', text="; ${en:'the version under development is', ru:'версия в разработке —'} **${pom.version}** (${en:'see', ru:'см.'} [Changelog](#changelog))")}.

Maven:

```xml
<dependency>
    <groupId>${pom.groupId}</groupId>
    <artifactId>${pom.artifactId}</artifactId>
    <version>${stableVersion}</version>
</dependency>
```

Gradle:

```groovy
implementation '${pom.groupId}:${pom.artifactId}:${stableVersion}'
```

${en:'The library needs Java 17 or newer.', ru:'Библиотеке нужна Java 17 или новее.'}

## ${en:'Quick start', ru:'Быстрый старт'}

```java
${widget:import(path='${examples}/QuickStartExample.java', region='library-imports')}
${widget:import(path='${examples}/QuickStartExample.java', region='jdk-imports')}
${widget:import(path='${examples}/QuickStartExample.java', region='quickstart')}```

Configure a storage with its setters and call `init()` before use; that is also how a Spring bean with<!--en-->
`init-method="init"` sets it up (see [Spring](#spring)). The id `1234567` is cut into groups of three digits:<!--en-->
every group but the last is a directory, the last one the file name, so the file is `<root>/123/456/7.dt`.<!--en-->
Хранилище настраивается сеттерами, перед использованием вызывается `init()`; так же его настраивает<!--ru-->
Spring-бин с `init-method="init"` (см. [Spring](#spring)). Id `1234567` разрезается на группы по три цифры:<!--ru-->
каждая группа, кроме последней, — каталог, последняя — имя файла, поэтому файл — `<root>/123/456/7.dt`.<!--ru-->

## ${en:'Which storage to use', ru:'Какое хранилище выбрать'}

| ${en:'You need', ru:'Нужно'} | ${en:'Use', ru:'Возьмите'} |
|---|---|
| ${en:'files on disk, one per id', ru:'файлы на диске, по одному на id'} | [`FileStorage`](#filestorage) |
| ${en:'the same interface in tests, without a disk', ru:'тот же интерфейс в тестах, без диска'} | [`MemoryStorage`](#memorystorage) |
| ${en:'less disk space for text, XML or JSON', ru:'меньше места на диске для текста, XML или JSON'} | [`GzipProxyStorage`](#gzipproxystorage) ${en:'over a `FileStorage`', ru:'поверх `FileStorage`'} |
| ${en:'files that nobody reads without the key', ru:'файлы, которые никто не прочитает без ключа'} | [`EncryptedProxyStorage`](#encryptedproxystorage)${en:', under the `GzipProxyStorage` if there is one', ru:', под `GzipProxyStorage`, если он есть'} |
| ${en:'one copy of a file that is attached many times', ru:'один экземпляр файла, приложенного много раз'} | [`DeduplicatingStorage`](#deduplicatingstorage) |
| ${en:'a hash or another tiny value for every id', ru:'хеш или другое крошечное значение на каждый id'} | [`RecordStorage`](#recordstorage) |
| ${en:'very many small files', ru:'очень много небольших файлов'} | [`PackStorage`](#packstorage), *${en:'not released yet', ru:'ещё не выпущено'}* |
| ${en:'small files in the database, without a shared disk', ru:'небольшие файлы в базе данных, без общего диска'} | [`JdbcStorage`](#jdbcstorage), *${en:'not released yet', ru:'ещё не выпущено'}* |
| ${en:'to read what another application stores', ru:'читать то, что хранит другое приложение'} | [`ReadOnlyFileStorage`](#readonlyfilestorage) |
| ${en:'to read a `PackStorage` while another application writes it', ru:'читать `PackStorage`, пока в него пишет другое приложение'} | [`ReadOnlyPackStorage`](#readonlypackstorage), *${en:'not released yet', ru:'ещё не выпущено'}* |
| ${en:'to change the storage while the application works', ru:'сменить хранилище, не останавливая приложение'} | [`FallbackStorage`](${en:'#moving-a-running-application-to-another-storage', ru:'#перевод-работающего-приложения-на-другое-хранилище'}) |

## ${en:'Storages', ru:'Хранилища'}

### FileStorage

${en:'One file per id on disk. With the default settings the root looks like this:', ru:'По файлу на id на диске. С настройками по умолчанию корень выглядит так:'}

```
<root>/
├── storage.properties     # the layout: datafileExtension=dt, maxSubdirNameLength=3<!--en-->
├── storage.properties     # структура: datafileExtension=dt, maxSubdirNameLength=3<!--ru-->
├── 7.dt                   # id 7
├── 123/
│   ├── 456/
│   │   └── 7.dt           # id 1234567
│   └── 4.dt               # id 1234
└── -12/
    └── 3.dt               # id -123
```

| ${en:'Setting', ru:'Настройка'} | ${en:'Default', ru:'По умолчанию'} | ${en:'What it does', ru:'Что делает'} |
|---|---|---|
| `rootDirectory` | | ${en:'The root of the storage; required.', ru:'Корень хранилища; обязательна.'} |
| `createRootDirectory` | `true` | ${en:'Whether `init()` creates a missing root. Turn it off where the storage already exists, so a misspelt path fails instead of starting an empty storage.', ru:'Создаёт ли `init()` отсутствующий корень. Выключите там, где хранилище уже есть, чтобы опечатка в пути приводила к ошибке, а не к новому пустому хранилищу.'} |
| `datafileExtension` | `dt` | ${en:'The extension of the data files, without the dot. Part of the format on disk.', ru:'Расширение файлов данных, без точки. Часть формата на диске.'} |
| `maxSubdirNameLength` | `3` | ${en:'The number of digits in a directory name. Part of the format on disk.', ru:'Число цифр в имени каталога. Часть формата на диске.'} |
| `syncOnSave` | `true` | ${en:'Whether a save returns only once the file is on the disk. It costs a few milliseconds a save, more on slow disks.', ru:'Возвращается ли сохранение только после того, как файл оказался на диске. Стоит несколько миллисекунд на сохранение, на медленных дисках больше.'} |
| `bufferSize` | `65536` | ${en:'The buffer of a copy, in bytes.', ru:'Буфер копирования, в байтах.'} |
| `trackStatistics` | `false` | ${en:'Whether the storage counts its changes by day, see [Statistics](#statistics).', ru:'Считает ли хранилище свои изменения по дням, см. [Статистика](#статистика).'} |
| `statisticsZone` | ${en:'the zone of the system', ru:'зона системы'} | ${en:'Where a day of the statistics begins and ends.', ru:'Где начинается и заканчивается день статистики.'} |
| `statisticsFlushInterval` | ${en:'5 s', ru:'5 с'} | ${en:'How often the counted changes are written.', ru:'Как часто посчитанные изменения записываются на диск.'} |
| `rebuildTime` | `03:00` | ${en:'When the storage walks its tree every day to recount it; `null` for no automatic walks.', ru:'Когда хранилище каждый день обходит дерево, чтобы пересчитать его; `null` — без автоматических обходов.'} |
| `temporaryFileMaxAge` | ${en:'1 day', ru:'1 день'} | ${en:'How long a temporary file of a save goes unwritten before a walk deletes it as the remains of a killed process.', ru:'Сколько временный файл сохранения может не меняться, прежде чем обход удалит его как остаток убитого процесса.'} |
| `clock` | ${en:'the system clock', ru:'системные часы'} | ${en:'The clock that dates the changes of the statistics; for tests.', ru:'Часы, которыми датируются изменения статистики; для тестов.'} |

A negative id keeps its minus in the first directory. `init()` writes the layout to `storage.properties`<!--en-->
and refuses a root that keeps another one, so a `FileStorage` set up with another extension or directory<!--en-->
length cannot mix its files into the tree. Directories whose names are not digits, such as `statistics/`<!--en-->
or another storage nested in the root, are left alone by the storage.<!--en-->
Отрицательный id сохраняет минус в первом каталоге. `init()` записывает структуру в `storage.properties`<!--ru-->
и отказывается открыть корень, где записана другая, поэтому `FileStorage`, настроенный на другое расширение<!--ru-->
или длину имени каталога, не смешает свои файлы с чужими. Каталоги, имена которых не состоят из цифр,<!--ru-->
например `statistics/` или другое хранилище внутри корня, хранилище не трогает.<!--ru-->

### MemoryStorage

A `ConcurrentHashMap` of byte arrays with the same contract and statistics, for tests and for data that<!--en-->
may be lost with the process. `setClock(Clock)` dates its statistics in tests.<!--en-->
`ConcurrentHashMap` массивов байтов с тем же контрактом и статистикой — для тестов и для данных,<!--ru-->
которые можно потерять вместе с процессом. `setClock(Clock)` задаёт дату статистики в тестах.<!--ru-->

```java
IStorage storage = new MemoryStorage();
```

### GzipProxyStorage

${en:'Compresses into another storage as the input is read, on the calling thread:', ru:'Сжимает в другое хранилище по ходу чтения входного потока, в вызывающем потоке:'}

${widget:import(path='${examples}/GzipExample.java', region='gzip', wrap='true')}

| ${en:'Setting', ru:'Настройка'} | ${en:'Default', ru:'По умолчанию'} | ${en:'What it does', ru:'Что делает'} |
|---|---|---|
| `originalStorage` | | ${en:'The storage of the compressed files; required.', ru:'Хранилище сжатых файлов; обязательна.'} |
| `filesizeStorage` | | ${en:'An optional storage of the uncompressed sizes that are not at the end of the files, as decimal text under the same id: of files of about 4 MB and more saved by versions before 1.1, and of all files over a storage of your own without `readTail()`. Without it `size()` decompresses such a file every time.', ru:'Необязательное хранилище несжатых размеров, которых нет в конце файлов, — десятичным текстом под тем же id: для файлов примерно от 4 МБ, сохранённых версиями до 1.1, и для всех файлов поверх вашего собственного хранилища без `readTail()`. Без него `size()` каждый раз распаковывает такой файл.'} |
| `compressionLevel` | `-1` (6) | ${en:'From 1 (fastest) to 9 (smallest). Level 9 compressed Java sources almost 3 times slower than level 6 for files 1% smaller.', ru:'От 1 (быстрее всего) до 9 (меньше всего). Уровень 9 сжимал исходники на Java почти втрое медленнее уровня 6, а файлы получались на 1% меньше.'} |
| `skipIncompressible` | `true` | ${en:'Whether a file whose first buffer shrinks by less than 3% is stored at level 0. Still a standard gzip.', ru:'Сохранять ли на уровне 0 файл, первый буфер которого сжимается меньше чем на 3%. Это всё равно стандартный gzip.'} |
| `bufferSize` | `65536` | ${en:'The buffer of the compression, and the sample that decides whether a file is compressible.', ru:'Буфер сжатия и та порция, по которой решается, сжимается ли файл.'} |

- `size()` is the size before compression; `getStorageInfo()` is that of the original storage, so its totals are compressed bytes.<!--en-->
- `size()` — размер до сжатия; `getStorageInfo()` — информация исходного хранилища, поэтому её итоги — в сжатых байтах.<!--ru-->
- The size is in the stored file itself: a gzip ends with the size of its content modulo 2^32, and a file of 4,000,000 bytes or more also ends with an empty gzip member of 34 bytes that holds the whole size. `size()` reads it there without checking the file, so it can be wrong for a `.gz` of several members that another tool put into the storage; `zcat` and older versions skip the member.<!--en-->
- Размер лежит в самом файле: gzip заканчивается размером содержимого по модулю 2^32, а файл от 4 000 000 байт — ещё и пустым блоком gzip в 34 байта, где размер записан целиком. `size()` читает его оттуда, не проверяя файл, поэтому может ошибиться на файле `.gz` из нескольких частей, который положила в хранилище другая программа; `zcat` и старые версии этот блок пропускают.<!--ru-->
- With a `filesizeStorage`, a save deletes the old size before it replaces the file, so a kept size always belongs to the stored version, even after a killed process.<!--en-->
- С `filesizeStorage` сохранение удаляет старый размер до замены файла, поэтому записанный размер всегда относится к сохранённой версии — даже после убитого процесса.<!--ru-->
- A failure of the input surfaces inside the save of the original storage, which then keeps the previous version: a truncated gzip is never stored.<!--en-->
- Ошибка входного потока проявляется внутри сохранения исходного хранилища, и оно оставляет прежнюю версию: обрезанный gzip никогда не сохраняется.<!--ru-->
- `write()` compresses with the JDK `GZIPOutputStream` and does not skip incompressible content.<!--en-->
- `write()` сжимает через `GZIPOutputStream` из JDK и не пропускает несжимаемое содержимое.<!--ru-->

### EncryptedProxyStorage

${en:'Keeps the files encrypted in another storage, with AES-256-GCM from the JDK: whoever gets the disk, a backup or a network share without the key cannot read them.', ru:'Хранит файлы в другом хранилище зашифрованными, через AES-256-GCM из JDK: тот, кому достался диск, резервная копия или сетевой каталог, без ключа их не прочтёт.'}

${widget:import(path='${examples}/EncryptionExample.java', region='encrypt', wrap='true')}

| ${en:'Setting', ru:'Настройка'} | ${en:'Default', ru:'По умолчанию'} | ${en:'What it does', ru:'Что делает'} |
|---|---|---|
| `originalStorage` | | ${en:'The storage of the encrypted files; required.', ru:'Хранилище зашифрованных файлов; обязательна.'} |
| `key` | | ${en:'The key of every saved file: 32 random bytes in Base64, not a password; required.', ru:'Ключ для каждого сохраняемого файла: 32 случайных байта в Base64, а не пароль; обязательна.'} |
| `previousKeys` | | ${en:'The keys that encrypted files before; they are still read.', ru:'Ключи, которыми файлы шифровались раньше; такие файлы по-прежнему читаются.'} |

- **A lost key means lost files.** Keep a copy of the key, and not in the backup of the files.<!--en-->
- **Потерян ключ — потеряны файлы.** Храните копию ключа, но не в резервной копии файлов.<!--ru-->
- It hides the content only, not the ids, the number of the files, their sizes and times. A file that was changed, cut off or renamed to another id is found; an older version of a file put back under its own id is not.<!--en-->
- Скрыто только содержимое, но не id, число файлов, их размеры и время. Изменённый, обрезанный или переименованный под другой id файл обнаруживается, а возвращённая на место прежняя версия того же файла — нет.<!--ru-->
- A stream gives a chunk of 64 KB only after it was checked. A damaged file throws `StorageFileDamagedException` when it is opened, or an `IOException` in the middle or at the end of the stream: until the stream ends normally, what was read is only the beginning of the file.<!--en-->
- Поток отдаёт кусок в 64 КБ только после его проверки. Повреждённый файл бросает `StorageFileDamagedException` при открытии или `IOException` в середине или в конце потока: пока поток не закончился нормально, прочитано только начало файла.<!--ru-->
- `size()` follows from the size of the stored file. `getStorageInfo()` is that of the original storage, so its totals include the encryption: 64 bytes for a file of up to 64 KB and 16 more for every further 64 KB.<!--en-->
- `size()` вычисляется по размеру сохранённого файла. `getStorageInfo()` — информация исходного хранилища, поэтому её итоги включают шифрование: 64 байта на файл до 64 КБ и ещё по 16 на каждые следующие 64 КБ.<!--ru-->
- A file that is not encrypted is refused with a `StorageException`. To encrypt an existing storage, [move it](#${en:'moving-a-running-application-to-another-storage', ru:'перевод-работающего-приложения-на-другое-хранилище'}) to an encrypted one with a root of its own. The deleted originals can stay on the disk and in old backups for a while.<!--en-->
- Незашифрованный файл отвергается с `StorageException`. Чтобы зашифровать существующее хранилище, [переведите его](#${en:'moving-a-running-application-to-another-storage', ru:'перевод-работающего-приложения-на-другое-хранилище'}) в зашифрованное со своим корнем. Удалённые оригиналы ещё какое-то время могут оставаться на диске и в старых резервных копиях.<!--ru-->

**${en:'To change the key', ru:'Чтобы сменить ключ'}**, ${en:'set the new one, keep the old one among `previousKeys` and call `reencrypt()`:', ru:'задайте новый, старый оставьте в `previousKeys` и вызовите `reencrypt()`:'}

${widget:import(path='${examples}/EncryptionExample.java', region='reencrypt', wrap='true')}

When it returns normally, only the backups still need the old key. A file that fails stays as it is, the others go on,<!--en-->
and the method throws at the end; run it again for the rest. Meanwhile only one instance in one process may change the<!--en-->
files.<!--en-->
Когда метод завершился без ошибки, старый ключ нужен только для резервных копий. Файл, с которым не получилось, остаётся<!--ru-->
как был, остальные перешифровываются, а в конце метод бросает исключение; чтобы закончить, запустите его снова. Всё это<!--ru-->
время менять файлы может только один экземпляр в одном процессе.<!--ru-->

**${en:'The format', ru:'Формат'}**, ${en:'for reading the files without this library. Numbers are big-endian, HKDF is RFC 5869 with SHA-256 and gives 32 bytes, `key` is the 32 bytes of the main key:', ru:'чтобы файлы можно было прочитать и без библиотеки. Числа записаны старшим байтом вперёд, HKDF — это RFC 5869 с SHA-256 и результатом в 32 байта, `key` — 32 байта основного ключа:'}

| ${en:'Bytes', ru:'Байты'} | ${en:'Content', ru:'Содержимое'} |
|---|---|
| 0–6 | `NANOFSE` |
| 7 | ${en:'the version of the format, 1', ru:'версия формата, 1'} |
| 8–15 | ${en:'the id of the key: the first 8 bytes of HKDF(`key`, salt = 32 zero bytes, info = `filestorage key id`)', ru:'идентификатор ключа: первые 8 байтов HKDF(`key`, salt = 32 нулевых байта, info = `filestorage key id`)'} |
| 16–47 | ${en:'the salt, random for every version of a file', ru:'соль, случайная для каждой версии файла'} |
| ${en:'from 48', ru:'с 48'} | ${en:'the content in chunks of 65,536 bytes, the last one shorter or as long, each encrypted and followed by its tag of 16 bytes; an empty file has one empty chunk', ru:'содержимое кусками по 65 536 байтов, последний короче или такой же; каждый зашифрован, за ним — его метка в 16 байтов; у пустого файла один пустой кусок'} |

${en:'A chunk is encrypted with AES-256-GCM: the key is HKDF(`key`, salt = the salt of the file, info = `filestorage file key`); the nonce is 3 zero bytes, the number of the chunk from 0 in 8 bytes, and a byte that is 1 for the last chunk and 0 for the others; the additional data are the 48 bytes of the header and the id of the file in 8 bytes.', ru:'Кусок шифруется через AES-256-GCM: ключ — HKDF(`key`, salt = соль файла, info = `filestorage file key`); nonce — 3 нулевых байта, номер куска с 0 в 8 байтах и байт, равный 1 у последнего куска и 0 у остальных; дополнительные данные — 48 байтов заголовка и id файла в 8 байтах.'}

### ReadOnlyFileStorage

${en:'For a process that only reads the storage of another application:', ru:'Для процесса, который только читает хранилище другого приложения:'}

${widget:import(path='${examples}/MaintenanceExample.java', region='readonly', wrap='true')}

Configure it with the extension and directory length of the storage that writes the root. `init()` refuses<!--en-->
a missing root, checks the layout without writing it and starts no thread; `getStorageInfo()` reads the<!--en-->
statistics the writing application keeps. As the filesize storage of a `GzipProxyStorage` it gives<!--en-->
the sizes that are there, and `size()` finds a missing one without keeping it.<!--en-->
Настройте его на расширение и длину имени каталога того хранилища, которое пишет в корень. `init()` отказывается<!--ru-->
открыть отсутствующий корень, проверяет структуру, не записывая её, и не запускает потоков; `getStorageInfo()`<!--ru-->
читает статистику, которую ведёт пишущее приложение. Как хранилище размеров `GzipProxyStorage` оно отдаёт<!--ru-->
размеры, которые в нём есть, а недостающий `size()` находит, не записывая.<!--ru-->

### RecordStorage

A small value for every file, such as its hash, costs a `FileStorage` one more file of a disk block. A<!--en-->
`RecordStorage` keeps the values as records of a fixed size in a few large files: 100,000 values of a few bytes with<!--en-->
ids from 1,000,000 up [take](${repo}/blob/master/src/test/java/com/nanolaba/filestorage/benchmark/RESULTS.md) 3 files and 3 MB on ext4 instead of 110,012 files and directories and 430 MB, and<!--en-->
listing their ids takes about 10 ms instead of half a second or more.<!--en-->
Небольшое значение для каждого файла, например его хеш, в `FileStorage` стоит ещё одного файла в целый блок диска.<!--ru-->
`RecordStorage` хранит значения записями постоянного размера в нескольких больших файлах: 100 000 значений по<!--ru-->
несколько байтов с id от 1 000 000 [занимают](${repo}/blob/master/src/test/java/com/nanolaba/filestorage/benchmark/RESULTS.md) на ext4 3 файла и 3 МБ вместо 110 012 файлов и каталогов и 430 МБ,<!--ru-->
а перечисление их id — около 10 мс вместо полусекунды и больше.<!--ru-->

${widget:import(path='${examples}/RecordsExample.java', region='records', wrap='true')}

| ${en:'Setting', ru:'Настройка'} | ${en:'Default', ru:'По умолчанию'} | ${en:'What it does', ru:'Что делает'} |
|---|---|---|
| `rootDirectory` | | ${en:'The root of the storage, a directory of its own; required.', ru:'Корень хранилища, отдельный каталог; обязательна.'} |
| `createRootDirectory` | `true` | ${en:'Whether `init()` creates a missing root.', ru:'Создаёт ли `init()` отсутствующий корень.'} |
| `recordSize` | `32` | ${en:'The size of a record in bytes, a power of two from 8 to 256; the content may be 5 bytes shorter. Part of the format on disk.', ru:'Размер записи в байтах, степень двойки от 8 до 256; содержимое может быть на 5 байтов короче. Часть формата на диске.'} |
| `recordsPerFile` | `65536` | ${en:'The number of consecutive ids in one file. Part of the format on disk.', ru:'Число идущих подряд id в одном файле. Часть формата на диске.'} |
| `syncOnSave` | `true` | ${en:'Whether a save or a delete returns only once it is on the disk.', ru:'Возвращаются ли сохранение и удаление только после того, как изменение оказалось на диске.'} |

- The place of a record follows from the id: with the defaults id 1,000,000 is in `<root>/15.rec`, the file of the ids from 983,040 to 1,048,575. The ids should be mostly consecutive, as those of a database sequence are: a file with a single record can take 2 MB. The space of a deleted value is used again by the same id only.<!--en-->
- Место записи следует из id: по умолчанию id 1 000 000 лежит в `<root>/15.rec` — файле для id от 983 040 до 1 048 575. Поэтому id должны идти в основном подряд, как из последовательности базы данных: файл с единственной записью может занять 2 МБ. Место удалённого значения займёт только тот же id.<!--ru-->
- A content that does not fit is refused with a `StorageException`, and the previous one stays.<!--en-->
- Содержимое, которое не помещается, отвергается с `StorageException`, а прежнее остаётся.<!--ru-->
- Every record has a checksum. A damaged one throws `StorageFileDamagedException` until it is saved again; `GzipProxyStorage` finds a damaged size from the file and keeps it again.<!--en-->
- У каждой записи есть контрольная сумма. Повреждённая бросает `StorageFileDamagedException`, пока её не сохранят снова; повреждённый размер `GzipProxyStorage` находит по самому файлу и записывает заново.<!--ru-->
- `init()` keeps the two sizes in `storage.properties` and refuses a root set up with others, or the root of a `FileStorage`. Versions before 1.1 do not have this storage.<!--en-->
- `init()` записывает оба размера в `storage.properties` и отказывается открыть корень с другими размерами или корень `FileStorage`. В версиях до 1.1 этого хранилища нет.<!--ru-->
- It also fits as the `filesizeStorage` of a `GzipProxyStorage`. Copy the sizes that a `FileStorage` keeps there into it with `forEachId()` and delete the old directory: an application that went back to it would read the old sizes of files replaced since.<!--en-->
- Подходит и как `filesizeStorage` для `GzipProxyStorage`. Размеры, которые там хранит `FileStorage`, скопируйте в него через `forEachId()`, а старый каталог удалите: приложение, вернувшееся к нему, прочитало бы прежние размеры файлов, заменённых с тех пор.<!--ru-->
- `getStorageInfo()` counts the records on every call; there is no history by day.<!--en-->
- `getStorageInfo()` пересчитывает записи при каждом вызове; истории по дням нет.<!--ru-->

### PackStorage

*Not released yet: version ${stableVersion} does not have it. To try it, [build ${devVersion} from source](#building-from-source).*<!--en-->
*Ещё не выпущено: в версии ${stableVersion} его нет. Чтобы попробовать, [соберите ${devVersion} из исходников](#сборка-из-исходников).*<!--ru-->

A small file costs a `FileStorage` a file of at least one disk block, and often a directory. A `PackStorage` keeps<!--en-->
files of up to 1 MB one after another in a few large ones, for thumbnails, signatures, letters or JSON; larger files<!--en-->
go to another storage. The ids may be any, unlike those of a `RecordStorage`. 100,000 files of 2 to 6 KB with ids<!--en-->
from 1,000,000 up [take](${repo}/blob/master/src/test/java/com/nanolaba/filestorage/benchmark/RESULTS.md) 5 files and 400 MB on ext4 instead of 110,012 files and directories and 625 MB, and listing<!--en-->
their ids takes less than 30 ms instead of half a second or more.<!--en-->
Небольшой файл стоит `FileStorage` файла хотя бы в один блок диска, а часто и каталога. `PackStorage` хранит файлы<!--ru-->
до 1 МБ один за другим в нескольких больших — для миниатюр, подписей, писем или JSON; файлы крупнее уходят в другое<!--ru-->
хранилище. Id, в отличие от `RecordStorage`, могут быть любыми. 100 000 файлов по 2–6 КБ с id от 1 000 000 [занимают](${repo}/blob/master/src/test/java/com/nanolaba/filestorage/benchmark/RESULTS.md)<!--ru-->
на ext4 5 файлов и 400 МБ вместо 110 012 файлов и каталогов и 625 МБ, а перечисление их id — меньше 30 мс вместо<!--ru-->
полусекунды и больше.<!--ru-->

${widget:import(path='${examples}/PackExample.java', region='pack', wrap='true')}

```
<root>/
├── 000001.pack            ${en:'a segment: 256 MB of files; it never changes once it is full', ru:'сегмент: 256 МБ файлов; заполненный больше не меняется'}
├── 000001.idx             ${en:'the list of the files in it, to open the storage quickly', ru:'список файлов в нём, чтобы хранилище быстро открывалось'}
├── 000002.pack            ${en:'the last segment, where files are saved', ru:'последний сегмент, куда сохраняются файлы'}
├── storage.lock           ${en:'locked while the storage is open', ru:'заблокирован, пока хранилище открыто'}
└── storage.properties
```

| ${en:'Setting', ru:'Настройка'} | ${en:'Default', ru:'По умолчанию'} | ${en:'What it does', ru:'Что делает'} |
|---|---|---|
| `rootDirectory` | | ${en:'The root of the storage, a directory of its own; required.', ru:'Корень хранилища, отдельный каталог; обязательна.'} |
| `createRootDirectory` | `true` | ${en:'Whether `init()` creates a missing root.', ru:'Создаёт ли `init()` отсутствующий корень.'} |
| `largeStorage` | | ${en:'The storage of the files that are too large to be packed, usually a `FileStorage` with a root of its own. Without it a larger file is refused with a `StorageException`.', ru:'Хранилище файлов, которые слишком велики для упаковки, обычно `FileStorage` со своим корнем. Без него файл крупнее отвергается с `StorageException`.'} |
| `maxPackedSize` | `1048576` | ${en:'The size in bytes of the largest packed file, up to 64 MB. Such a file is in memory while it is saved or read.', ru:'Размер в байтах самого большого упакованного файла, до 64 МБ. Такой файл целиком в памяти, пока его сохраняют или читают.'} |
| `segmentSize` | `268435456` | ${en:'The size in bytes at which a segment is full, up to 1 GB.', ru:'Размер в байтах, при котором сегмент заполнен, до 1 ГБ.'} |
| `syncOnSave` | `true` | ${en:'Whether a save or a delete returns only once it is on the disk.', ru:'Возвращаются ли сохранение и удаление только после того, как изменение оказалось на диске.'} |

- **Only one `PackStorage` can open a root.** `init()` locks it. Other processes can read it with a [`ReadOnlyPackStorage`](#readonlypackstorage). Close the writer when done. Spring does it by itself. If the process is killed, the next `init()` reads the last segment again and recovers the saved files.<!--en-->
- **Корень может открыть только один `PackStorage`.** `init()` его блокирует. Другие процессы могут читать его через [`ReadOnlyPackStorage`](#readonlypackstorage). В конце пишущее хранилище нужно закрыть; Spring делает это сам. Если процесс убит, следующий `init()` перечитает последний сегмент и восстановит сохранённые файлы.<!--ru-->
- **Call `rebuild()` regularly**, say every night: a delete or a replace leaves the old content where it is. `rebuild()` copies the files out of every segment that is more than half garbage and deletes the segment, while files are saved and read. It needs free space for the copies, at most half a segment at a time.<!--en-->
- **Регулярно вызывайте `rebuild()`**, например каждую ночь: удаление и замена оставляют старое содержимое на месте. `rebuild()` копирует файлы из каждого сегмента, где мусора больше половины, и удаляет этот сегмент; файлы в это время можно сохранять и читать. Для копий нужно свободное место, не больше половины сегмента за раз.<!--ru-->
- **Back up the root with any tool, but not while `rebuild()` runs:** a file could move from a segment that is not copied yet into one that is. A full segment never changes, so an incremental backup copies only the new ones. Leave out `storage.lock`, which Windows lets nobody read while the storage is open; the `.idx` files may be missing too.<!--en-->
- **Корень копируется в резервную копию чем угодно, но не во время `rebuild()`:** файл мог бы переехать из сегмента, который ещё не скопирован, в уже скопированный. Заполненный сегмент не меняется, поэтому инкрементальная копия берёт только новые. Файл `storage.lock` пропускайте: в Windows его никто не прочитает, пока хранилище открыто; файлов `.idx` тоже может не быть.<!--ru-->
- Every file has a checksum, checked at every read: a damaged one throws `StorageFileDamagedException` until it is saved again, and `rebuild()` leaves its segment alone.<!--en-->
- У каждого файла есть контрольная сумма, и она проверяется при каждом чтении: повреждённый бросает `StorageFileDamagedException`, пока его не сохранят снова, а его сегмент `rebuild()` не трогает.<!--ru-->
- The index of the files is in memory, 30 to 60 bytes for each, and about as much again for each file in the last segment.<!--en-->
- Saves with `syncOnSave` go to the disk one at a time: in the same measurement one thread saved about twice as fast as to a `FileStorage`, but eight threads about half as fast. For a mass import turn `syncOnSave` off.<!--en-->
- Индекс файлов лежит в памяти, по 30–60 байтов на каждый, и ещё примерно столько же на каждый файл последнего сегмента.<!--ru-->
- Сохранения с `syncOnSave` идут на диск по одному: в том же измерении один поток сохранял примерно вдвое быстрее, чем в `FileStorage`, а восемь потоков — примерно вдвое медленнее. Для массовой загрузки отключите `syncOnSave`.<!--ru-->
- Under a `GzipProxyStorage` or an `EncryptedProxyStorage` the size after compression or encryption decides whether a file is packed.<!--en-->
- Под `GzipProxyStorage` или `EncryptedProxyStorage` решает размер после сжатия или шифрования.<!--ru-->
- `getStorageInfo()` adds up the packed files and those of the `largeStorage`; there is no history by day. Versions up to 1.1 do not have this storage.<!--en-->
- `getStorageInfo()` складывает упакованные файлы и файлы `largeStorage`; истории по дням нет. В версиях по 1.1 включительно этого хранилища нет.<!--ru-->

`cp` finds no separate files here, so `PackExport` takes them out of a root that nobody has open, such as a backup. It<!--en-->
only reads, and works on a disk mounted for reading only. `exportAll(target)` takes all packed files:<!--en-->
Отдельных файлов для `cp` здесь нет, поэтому из корня, который никем не открыт, например из резервной копии, их<!--ru-->
достаёт `PackExport`. Он только читает и работает с диском, подключённым лишь для чтения. `exportAll(target)` достаёт<!--ru-->
все упакованные файлы:<!--ru-->

${widget:import(path='${examples}/PackExample.java', region='export', wrap='true')}

${en:'Or from the command line, all packed files or those with the ids given:', ru:'Или из командной строки — все упакованные файлы или только с указанными id:'}

```
java -cp filestorage.jar:nanolog.jar com.nanolaba.filestorage.plain.PackExport <root> <target> [id ...]
```

To move between a `FileStorage` and a `PackStorage`, in either direction, use a [`FallbackStorage`](#moving-a-running-application-to-another-storage).<!--en-->
Переехать с `FileStorage` на `PackStorage` или обратно помогает [`FallbackStorage`](#перевод-работающего-приложения-на-другое-хранилище).<!--ru-->

### ReadOnlyPackStorage

*Not released yet. To try it, [build ${devVersion} from source](#building-from-source).*<!--en-->
*Ещё не выпущено. Чтобы попробовать, [соберите ${devVersion} из исходников](#сборка-из-исходников).*<!--ru-->

To read the files of a [`PackStorage`](#packstorage) while another application writes them, open the same root<!--en-->
with a `ReadOnlyPackStorage`. It takes no lock on the root and writes nothing.<!--en-->
Чтобы читать файлы [`PackStorage`](#packstorage), пока в него пишет другое приложение, откройте тот же корень<!--ru-->
через `ReadOnlyPackStorage`. Он не блокирует корень и ничего в него не пишет.<!--ru-->

${widget:import(path='${examples}/ReadOnlyPackExample.java', region='readonlypack', wrap='true')}

If the writer uses a `largeStorage`, give the reader a read-only storage over the same files, as above.<!--en-->
Otherwise leave out `large` and the call to `setLargeStorage()`. `init()` refuses a missing root.<!--en-->
Если у пишущего хранилища есть `largeStorage`, задайте его и здесь: хранилище только для чтения над теми же<!--ru-->
файлами, как в примере. Если нет, уберите `large` и вызов `setLargeStorage()`. Отсутствующий корень `init()`<!--ru-->
отвергает.<!--ru-->

The reader keeps its own index and follows the log before every read, even when the writer moves files during<!--en-->
`rebuild()`. On the same machine, a read after a successful `save()` sees the new version. Over NFS or SMB it<!--en-->
may appear later.<!--en-->
Читающее хранилище держит свой индекс и перед каждым чтением дочитывает журнал, даже если `rebuild()` в это<!--ru-->
время переносит файлы. На той же машине чтение после успешного `save()` видит новую версию. Через NFS или SMB<!--ru-->
она может появиться позже.<!--ru-->

Every read lists the files in the root directory, even if nothing has changed. Calls on the same reader wait<!--en-->
for one another while it updates the index. Here is how long `size()` took with different numbers of segments.<!--en-->
При каждом чтении хранилище получает список файлов в корневом каталоге, даже если ничего не изменилось. Пока<!--ru-->
один поток обновляет индекс, остальные потоки, которые читают через тот же экземпляр, ждут. Вот сколько времени<!--ru-->
занял вызов `size()` при разном числе сегментов.<!--ru-->

| Segments | Linux | Windows |<!--en-->
| Сегментов | Linux | Windows |<!--ru-->
| ---: | ---: | ---: |
| 1 | 0.015 ms | 0.2 ms |<!--en-->
| 100 | 0.2 ms | 0.6 ms |<!--en-->
| 1,000 | 1.2 ms | 2.6 ms |<!--en-->
| 1 | 0,015 мс | 0,2 мс |<!--ru-->
| 100 | 0,2 мс | 0,6 мс |<!--ru-->
| 1 000 | 1,2 мс | 2,6 мс |<!--ru-->

During a save or delete the reader can see a complete entry before the writer forces it to disk. If that fails<!--en-->
and the writer withdraws the entry, the next read sees the previous version again.<!--en-->
Во время сохранения или удаления можно увидеть запись, которая уже дописана, но ещё не принудительно записана<!--ru-->
на диск. Если это не удастся и пишущий процесс её отзовёт, следующее чтение снова увидит прежнюю версию.<!--ru-->

`save()`, `stage()`, `write()`, `delete()` and `rebuild()` throw `UnsupportedOperationException`.<!--en-->
`save()`, `stage()`, `write()`, `delete()` и `rebuild()` бросают `UnsupportedOperationException`.<!--ru-->

### DeduplicatingStorage

${en:'Stores equal files once: a content is kept under its SHA-256, and an id only refers to it. For files that come again and again, such as a form or a scan attached to many letters:', ru:'Хранит одинаковые файлы один раз: содержимое лежит под своим SHA-256, а id только ссылается на него. Для файлов, которые приходят снова и снова, например бланка или скана, приложенного ко многим письмам:'}

${widget:import(path='${examples}/DeduplicationExample.java', region='deduplicate', wrap='true')}

```
<root>/
├── contents/ab/cd/abcd….dt    ${en:'the content with this SHA-256', ru:'содержимое с этим SHA-256'}
├── references/                ${en:'the hash and the size for every id, in records of 128 bytes', ru:'хеш и размер для каждого id, записями по 128 байтов'}
└── storage.properties
```

${en:'It pays only if there are enough copies. Measure it on the storage you have:', ru:'Это окупается, только если копий достаточно. Проверьте на том хранилище, которое у вас есть:'}

${widget:import(path='${examples}/DeduplicationExample.java', region='copies', wrap='true')}

| ${en:'Setting', ru:'Настройка'} | ${en:'Default', ru:'По умолчанию'} | ${en:'What it does', ru:'Что делает'} |
|---|---|---|
| `rootDirectory` | | ${en:'The root of the storage, a directory of its own; required.', ru:'Корень хранилища, отдельный каталог; обязательна.'} |
| `createRootDirectory` | `true` | ${en:'Whether `init()` creates a missing root.', ru:'Создаёт ли `init()` отсутствующий корень.'} |
| `references` | | ${en:'Another storage for the references, for instance a `FileStorage` if the ids are far apart. Without it they are a `RecordStorage` inside the root.', ru:'Другое хранилище для ссылок, например `FileStorage`, если id идут с большими промежутками. Без настройки это `RecordStorage` внутри корня.'} |
| `syncOnSave` | `true` | ${en:'Whether a save returns only once the content and then its reference are on the disk.', ru:'Возвращается ли сохранение только после того, как на диске оказались содержимое, а за ним ссылка.'} |

- **Call `rebuild()` regularly**, say every night: a delete or a replace changes the reference only, and `rebuild()` deletes the contents that no file refers to any more. It works while files are saved, and spares what was saved within the last day.<!--en-->
- **Регулярно вызывайте `rebuild()`**, например каждую ночь: удаление и замена меняют только ссылку, а содержимое, на которое больше не ссылается ни один файл, удаляет `rebuild()`. Он работает, пока файлы сохраняются, и не трогает сохранённое за последние сутки.<!--ru-->
- **The references are data.** Without them nobody knows which file a content is. Back them up before the contents, and not while `rebuild()` runs. If they are lost, restore them before the next `rebuild()`, which would take the contents for garbage. It deletes nothing if a reference can't be read or if there are no files at all.<!--en-->
- **Ссылки — это данные.** Без них неизвестно, какому файлу принадлежит содержимое. Копируйте их в резервную копию раньше содержимого и не во время `rebuild()`. Если они потеряны, восстановите их до следующего `rebuild()`, который принял бы содержимое за мусор. Он ничего не удаляет, если какая-то ссылка не читается или если файлов нет вовсе.<!--ru-->
- One damaged content damages all files that refer to it. A content that is missing or has another size throws `StorageFileDamagedException`, and saving the same file again repairs it.<!--en-->
- Одно повреждённое содержимое портит все файлы, которые на него ссылаются. Если содержимого нет или его размер другой, бросается `StorageFileDamagedException`; повторное сохранение того же файла исправляет это.<!--ru-->
- A `GzipProxyStorage` works over it, with the same level for all files: equal files give equal `.gz` files, except between `save()` and `write()`, and possibly after an update of the JDK. An `EncryptedProxyStorage` over it finds no copies, since a file is encrypted in another way every time.<!--en-->
- `GzipProxyStorage` поверх него работает, если уровень сжатия у всех файлов один: одинаковые файлы дают одинаковые `.gz` — кроме сохранённых через `save()` и через `write()` и, возможно, после обновления JDK. `EncryptedProxyStorage` поверх него копий не находит: файл каждый раз шифруется по-другому.<!--ru-->
- Several processes may read a root, but only one instance in one process may write to it. Versions before 1.1 do not have this storage.<!--en-->
- Читать корень могут несколько процессов, а писать в него — только один экземпляр в одном процессе. В версиях до 1.1 этого хранилища нет.<!--ru-->

### JdbcStorage

Some applications have a database but no good place for files: several instances without a shared disk, or a backup<!--en-->
that covers only the database. A `JdbcStorage` keeps small files as rows of one table. JDBC is part of the JDK, so<!--en-->
there is no new dependency. Create the table yourself; this one is for PostgreSQL:<!--en-->
У некоторых приложений есть база данных, но нет подходящего места для файлов: экземпляров несколько, а общего диска<!--ru-->
нет, или резервная копия делается только с базы. `JdbcStorage` хранит небольшие файлы строками одной таблицы. JDBC<!--ru-->
входит в JDK, поэтому новой зависимости нет. Таблицу создайте сами, эта — для PostgreSQL:<!--ru-->

```sql
create table stored_file (
    id        bigint primary key,
    file_size bigint not null,
    saved     timestamp not null,    -- ${en:'in UTC', ru:'в UTC'}
    content   bytea not null         -- ${en:'blob in H2', ru:'в H2 — blob'}
);
```

With `JOIN` a file follows the transaction of the application without `stage()`: it is saved with the commit, and a<!--en-->
rollback takes it back. With Spring:<!--en-->
С `JOIN` файл следует за транзакцией приложения и без `stage()`: он сохраняется вместе с ней, а откат его отменяет.<!--ru-->
В Spring:<!--ru-->

${widget:import(path='${examples}/JdbcExample.java', region='jdbc-storage', wrap='true')}

${widget:import(path='${examples}/JdbcExample.java', region='jdbc-attach', wrap='true')}

| ${en:'Setting', ru:'Настройка'} | ${en:'Default', ru:'По умолчанию'} | ${en:'What it does', ru:'Что делает'} |
|---|---|---|
| `dataSource` | | ${en:'Where the connections come from, one for every call; use a pool. Required.', ru:'Откуда берутся соединения, по одному на каждый вызов; используйте пул. Обязательна.'} |
| `table` | `stored_file` | ${en:'The table, with a schema before a dot if it needs one. `init()` checks that it is there and creates nothing.', ru:'Таблица, при необходимости со схемой через точку. `init()` проверяет, что она есть, и ничего не создаёт.'} |
| `maxFileSize` | 10 ${en:'MB', ru:'МБ'} | ${en:'The largest file that is saved, in bytes, up to 1 GB.', ru:'Наибольший размер сохраняемого файла в байтах, не больше 1 ГБ.'} |
| `openTransaction` | `REFUSE` | ${en:'What to do with a connection that has autocommit off: `REFUSE` throws a `StorageException`, `JOIN` leaves the commit to the application, `COMMIT` commits after every call.', ru:'Что делать с соединением, у которого выключен автокоммит: `REFUSE` бросает `StorageException`, `JOIN` оставляет коммит приложению, `COMMIT` фиксирует после каждого вызова.'} |

- Autocommit that is off means either a transaction of the application or a pool that gives all its connections so, and JDBC does not tell which. The wrong guess would lose files or commit what the application wants to roll back, so the storage does not guess: with the default the application fails at `init()` instead. Set `COMMIT` for such a pool. With `JOIN` over such a pool a file saved outside a transaction is lost, since nobody commits it; `init()` logs a warning then.<!--en-->
- Выключенный автокоммит означает либо транзакцию приложения, либо пул, который отдаёт так все соединения, а JDBC их не различает. При неверной догадке файл потеряется или зафиксируется то, что приложение хотело откатить, поэтому хранилище не гадает: по умолчанию приложение упадёт ещё в `init()`. Для такого пула укажите `COMMIT`. С `JOIN` поверх такого пула файл, сохранённый вне транзакции, потеряется, потому что его никто не зафиксирует; об этом `init()` предупреждает в логе.<!--ru-->
- With `JOIN` call `save()` inside the transaction. Do not `stage()` a file and commit it in `afterCommit()` as [with the other storages](#a-file-in-a-transactional-method): Spring still gives the connection of the transaction that is over, and if the pool has autocommit off, the file is lost without an exception.<!--en-->
- С `JOIN` вызывайте `save()` внутри транзакции. Не откладывайте файл через `stage()` с фиксацией в `afterCommit()`, как [с другими хранилищами](#файл-в-методе-с-transactional): Spring ещё отдаёт соединение уже законченной транзакции, и если у пула выключен автокоммит, файл пропадёт без исключения.<!--ru-->
- It is for small files. A file is in memory as a whole while it is saved or read, and a longer content than `maxFileSize` is refused with a `StorageException`; the previous version stays. In return a stream of `readAsStream()` that nobody closes holds no connection.<!--en-->
- Оно для небольших файлов. При сохранении и чтении файл целиком лежит в памяти, а содержимое больше `maxFileSize` отвергается с `StorageException`, и прежняя версия остаётся. Зато поток из `readAsStream()`, который никто не закрыл, не держит соединение.<!--ru-->
- The library is tested with PostgreSQL and H2. The statements are plain SQL and may work elsewhere, but try them first.<!--en-->
- Библиотека проверена с PostgreSQL и H2. Запросы — обычный SQL и могут работать и с другими базами, но сначала проверьте.<!--ru-->
- `getStorageInfo()` counts the rows on every call, by the day they were saved, in UTC; the files deleted or replaced since are not known.<!--en-->
- `getStorageInfo()` пересчитывает строки при каждом вызове, по дням сохранения в UTC; об удалённых и заменённых с тех пор файлах ничего не известно.<!--ru-->
- Several instances and processes may use one table. [`FallbackStorage`](#moving-a-running-application-to-another-storage) moves an application from a disk to the table and back.<!--en-->
- Одну таблицу могут использовать несколько экземпляров и процессов. Перевести приложение с диска на таблицу и обратно поможет [`FallbackStorage`](#перевод-работающего-приложения-на-другое-хранилище).<!--ru-->

## ${en:'Saving', ru:'Сохранение'}

`save(id, in)` replaces the file with this id and closes the input, whether it succeeds or not; if it<!--en-->
fails, the previous version stays. It returns a `SaveResult`: the number of bytes read from the input and<!--en-->
their SHA-256 in lowercase hex, the hash of the content as it was given, not of what a `GzipProxyStorage`<!--en-->
keeps on disk.<!--en-->
`save(id, in)` заменяет файл с этим id и закрывает входной поток, успешно или нет; при неудаче остаётся<!--ru-->
прежняя версия. Метод возвращает `SaveResult`: число прочитанных из потока байтов и их SHA-256<!--ru-->
в шестнадцатеричном виде строчными буквами — хеш содержимого в том виде, в каком его передали, а не того,<!--ru-->
что `GzipProxyStorage` держит на диске.<!--ru-->

### ${en:'Content the application produces: write', ru:'Содержимое, которое производит приложение: write'}

`write(id, writer)` saves what the writer writes to an `OutputStream`, for a generated document or an<!--en-->
archive, without holding it in memory or running a second thread for a pipe. The writer may close the stream.<!--en-->
`write(id, writer)` сохраняет то, что пишет `writer` в `OutputStream`, — для сгенерированного документа<!--ru-->
или архива, не держа его в памяти и не запуская второй поток ради pipe. `writer` может закрыть поток.<!--ru-->

${widget:import(path='${examples}/WriteExample.java', region='write', wrap='true')}

### ${en:'A file in a database transaction: stage', ru:'Файл в транзакции базы данных: stage'}

`stage(id, in)` writes a new version without showing it: until `commit()` readers get the previous version.<!--en-->
Stage the file inside the transaction, commit it after the database commits, and let try-with-resources<!--en-->
discard it when anything before fails:<!--en-->
`stage(id, in)` записывает новую версию, не показывая её: до `commit()` читатели получают прежнюю.<!--ru-->
Подготовьте файл внутри транзакции, зафиксируйте его после коммита базы, а при любой ошибке раньше<!--ru-->
try-with-resources выбросит его сам:<!--ru-->

${widget:import(path='${examples}/StagedSaveExample.java', region='stage', wrap='true')}

A staged file that is neither committed nor discarded, as in a process that dies, is a temporary file next<!--en-->
to its target; the next walk of the tree deletes it once it is older than `temporaryFileMaxAge`.<!--en-->
Файл, который не зафиксировали и не выбросили, например в убитом процессе, — это временный файл рядом с целевым;<!--ru-->
следующий обход дерева удалит его, когда он станет старше `temporaryFileMaxAge`.<!--ru-->

Where Spring commits the transaction, see [A file in a `@Transactional` method](#a-file-in-a-transactional-method).<!--en-->
Если транзакцией управляет Spring, см. [Файл в методе с `@Transactional`](#файл-в-методе-с-transactional).<!--ru-->

## ${en:'Reading, listing and deleting', ru:'Чтение, перечисление и удаление'}

- `readAsStream(id)` opens the file; the caller closes the stream. `read(id, out)` copies it into a stream and leaves that stream open. On Windows a file of a `FileStorage` can't be replaced while a stream of it is open: the save tries for about two seconds and then fails, so close the streams soon. While one process replaces a file there, another may not find it for a few milliseconds; within one storage that can't happen.<!--en-->
- `readAsStream(id)` открывает файл; закрывает поток вызывающий. `read(id, out)` копирует файл в поток и оставляет этот поток открытым. В Windows файл в `FileStorage` нельзя заменить, пока открыт его поток: сохранение повторяет попытки около двух секунд и завершается ошибкой, поэтому закрывайте потоки сразу. Пока один процесс заменяет там файл, другой может несколько миллисекунд его не находить; внутри одного хранилища такого не бывает.<!--ru-->
- `size(id)` is the size as saved, `0` for a missing file; `isExists(id)` tells whether there is a file.<!--en-->
- `size(id)` — размер в том виде, в каком файл сохранили, `0` для отсутствующего; `isExists(id)` говорит, есть ли файл.<!--ru-->
- `readTail(id, maxBytes)` reads the end of a file and its size at once, for a format that keeps something there. `FileStorage`, `MemoryStorage`, `RecordStorage`, `PackStorage`, `ReadOnlyPackStorage`, `DeduplicatingStorage`, `JdbcStorage` and an `EncryptedProxyStorage` over one of them implement it.<!--en-->
- `readTail(id, maxBytes)` за один раз читает конец файла и его размер — для формата, который хранит там что-нибудь. Есть в `FileStorage`, `MemoryStorage`, `RecordStorage`, `PackStorage`, `ReadOnlyPackStorage`, `DeduplicatingStorage`, `JdbcStorage` и в `EncryptedProxyStorage` поверх любого из них.<!--ru-->
- `delete(id)` of a missing file does nothing.<!--en-->
- `delete(id)` отсутствующего файла ничего не делает.<!--ru-->
- `forEachId(action)` visits every stored id, in no particular order: to find the files a database no longer refers to, or to check every file. A staged file is not visited until it is committed.<!--en-->
- `forEachId(action)` обходит все хранимые id в произвольном порядке: чтобы найти файлы, на которые база больше не ссылается, или проверить каждый файл. Подготовленный через `stage()` файл не попадает в обход, пока его не зафиксируют.<!--ru-->

${widget:import(path='${examples}/MaintenanceExample.java', region='cleanup', wrap='true')}

## ${en:'Errors', ru:'Ошибки'}

| ${en:'Situation', ru:'Ситуация'} | ${en:'Thrown', ru:'Исключение'} |
|---|---|
| ${en:'A `null` id', ru:'id равен `null`'} | `NullPointerException` |
| ${en:'Reading a file that is not there', ru:'Чтение отсутствующего файла'} | `StorageFileNotFoundException` |
| ${en:'Reading a damaged record of a `RecordStorage`, or a damaged packed file of a `PackStorage`', ru:'Чтение повреждённой записи `RecordStorage` или повреждённого упакованного файла `PackStorage`'} | `StorageFileDamagedException` |
| ${en:'Saving a file over `maxPackedSize` to a `PackStorage` without a `largeStorage`', ru:'Сохранение файла больше `maxPackedSize` в `PackStorage` без `largeStorage`'} | `StorageException` |
| ${en:'Saving a file over `maxFileSize` to a `JdbcStorage`, or a connection with autocommit off under `REFUSE`', ru:'Сохранение файла больше `maxFileSize` в `JdbcStorage` или соединение с выключенным автокоммитом при `REFUSE`'} | `StorageException` |
| ${en:'Reading a file of a `DeduplicatingStorage` or a `JdbcStorage` whose content is missing or has another size', ru:'Чтение файла `DeduplicatingStorage` или `JdbcStorage`, у которого пропало содержимое или изменился его размер'} | `StorageFileDamagedException` |
| ${en:'Reading a file of an `EncryptedProxyStorage` that was changed on the disk', ru:'Чтение файла `EncryptedProxyStorage`, который изменили на диске'} | ${en:'`StorageFileDamagedException`, or an `IOException` of the stream', ru:'`StorageFileDamagedException` или `IOException` потока'} |
| ${en:'Any other failure, such as an I/O error', ru:'Любая другая ошибка, например ввода-вывода'} | `StorageException` |
| ${en:'A method the storage does not support, such as `save` of a `ReadOnlyFileStorage`', ru:'Метод, который хранилище не поддерживает, например `save` у `ReadOnlyFileStorage`'} | `UnsupportedOperationException` |
| ${en:'Any storage but `MemoryStorage` and `GzipProxyStorage` used before `init()`, or a `PackStorage` after `close()`', ru:'Любое хранилище, кроме `MemoryStorage` и `GzipProxyStorage`, используется до `init()`, или `PackStorage` — после `close()`'} | `IllegalStateException` |

`StorageFileNotFoundException` and `StorageFileDamagedException` extend `StorageException`, so a web layer can tell "no such file" (a 404)<!--en-->
from "the storage failed" (a 500) without asking `isExists()` first, which another thread may make stale.<!--en-->
`StorageException.getFileId()` names the file, or is `null` for a failure of the whole storage.<!--en-->
`StorageFileNotFoundException` и `StorageFileDamagedException` наследуют `StorageException`, поэтому веб-слой отличает «нет такого файла» (404)<!--ru-->
от «хранилище сломалось» (500), не спрашивая сначала `isExists()`, ответ которого другой поток может сделать устаревшим.<!--ru-->
`StorageException.getFileId()` называет файл или равен `null` для ошибки всего хранилища.<!--ru-->

## ${en:'Durability', ru:'Надёжность записи'}

A save writes `<name>.<counter>.tmp` next to its target and renames it over the target, atomically.<!--en-->
With `syncOnSave` the data is forced to the disk before the rename and the directory after it, so after<!--en-->
a power loss the name holds either the old or the new content. Windows cannot force a directory: there<!--en-->
the rename itself may be lost, giving the previous version back. A rename that fails on Windows because<!--en-->
another thread replaces the same file is retried for about two seconds.<!--en-->
Сохранение пишет `<имя>.<счётчик>.tmp` рядом с целевым файлом и атомарно переименовывает его поверх целевого.<!--ru-->
С `syncOnSave` данные сбрасываются на диск до переименования, а каталог — после, поэтому после отключения<!--ru-->
питания под этим именем лежит либо старое, либо новое содержимое. Windows не умеет сбрасывать каталог: там<!--ru-->
само переименование может потеряться, и вернётся прежняя версия. Переименование, которое в Windows не удалось<!--ru-->
из-за того, что другой поток заменяет тот же файл, повторяется около двух секунд.<!--ru-->

A `RecordStorage` writes a record in place, inside one sector of the disk. A reader that meets a half-written<!--en-->
record reads it again, and a save that fails puts the previous record back.<!--en-->
`RecordStorage` пишет запись на её месте, внутри одного сектора диска. Читатель, который застал запись<!--ru-->
недописанной, читает её ещё раз, а неудачное сохранение возвращает прежнюю.<!--ru-->

A `PackStorage` only adds to the end of the last segment. A save that a crash cut off is dropped at the next<!--en-->
`init()`, with a warning in the log, and the previous version stays.<!--en-->
`PackStorage` только дописывает в конец последнего сегмента. Сохранение, которое оборвал сбой, следующий `init()`<!--ru-->
отбрасывает с предупреждением в логе, и остаётся прежняя версия.<!--ru-->

A `JdbcStorage` is as durable as the database makes a transaction.<!--en-->
`JdbcStorage` хранит файлы настолько надёжно, насколько база данных хранит свои транзакции.<!--ru-->

## ${en:'Statistics', ru:'Статистика'}

With `trackStatistics` a `FileStorage` counts every save and delete in memory and keeps a history by day:<!--en-->
С `trackStatistics` хранилище `FileStorage` считает каждое сохранение и удаление в памяти и ведёт историю по дням:<!--ru-->

${widget:import(path='${examples}/StatisticsExample.java', region='statistics', wrap='true')}

| `DayInfo` | ${en:'Meaning', ru:'Значение'} |
|---|---|
| `date` | ${en:'The day, in the zone of the statistics.', ru:'День в зоне статистики.'} |
| `addedFiles`, `addedBytes` | ${en:'Files saved that day, new ones and new versions, and their size.', ru:'Файлы, сохранённые за день, — новые и новые версии, — и их размер.'} |
| `removedFiles`, `removedBytes` | ${en:'Files deleted or replaced that day, and their size.', ru:'Файлы, удалённые или заменённые за день, и их размер.'} |
| `files`, `bytes` | ${en:'Files at the end of the day (today: now), and their size.', ru:'Файлы на конец дня (сегодня — на текущий момент) и их размер.'} |
| `volumeTotal`, `volumeFree` | ${en:'The size and the free space of the volume, the last measure of the day, or `-1`.', ru:'Размер тома и свободное место на нём, последнее измерение за день, или `-1`.'} |
| `exact` | ${en:'`false` for a day restored from the files that are there, without the ones deleted since.', ru:'`false` для дня, восстановленного по лежащим файлам, без удалённых с тех пор.'} |

- A save or a delete only changes counters in memory; a daemon thread writes them every `statisticsFlushInterval` and measures the volume once an hour. Changes not yet written are lost if the process dies.<!--en-->
- Сохранение или удаление меняет только счётчики в памяти; поток-демон записывает их каждые `statisticsFlushInterval` и раз в час измеряет том. Не записанные изменения теряются, если процесс умирает.<!--ru-->
- Every day at `rebuildTime`, and a minute after `init()` if a walk was missed, another daemon thread walks the tree and recounts the files by the day of their modification time, which corrects the totals. `rebuild()` runs such a walk at once; it also deletes the temporary files of killed saves. Automatic walks of a root run at most once in 20 hours across all instances and processes.<!--en-->
- Каждый день в `rebuildTime` и через минуту после `init()`, если обход был пропущен, другой поток-демон обходит дерево и пересчитывает файлы по дням их времени изменения, что исправляет итоги. `rebuild()` запускает такой обход сразу; он же удаляет временные файлы убитых сохранений. Автоматические обходы одного корня выполняются не чаще раза в 20 часов на все экземпляры и процессы.<!--ru-->
- Instances and processes that write one root add up their changes under a file lock. Close a tracking storage (`close()`, or try-with-resources), or its threads outlive it.<!--en-->
- Экземпляры и процессы, пишущие в один корень, складывают свои изменения под файловой блокировкой. Закрывайте хранилище со статистикой (`close()` или try-with-resources), иначе его потоки переживут его.<!--ru-->
- Without `trackStatistics` a save takes no lock and counts nothing, and `getStorageInfo()` reads what an instance with statistics or an explicit `rebuild()` wrote.<!--en-->
- Без `trackStatistics` сохранение не берёт блокировок и ничего не считает, а `getStorageInfo()` читает то, что записал экземпляр со статистикой или явный `rebuild()`.<!--ru-->
- The statistics are kept in `<root>/statistics/`: a CSV file per year with a row per day, and `statistics.properties`. The totals also go to `<root>/info.properties`, which older versions read.<!--en-->
- Статистика хранится в `<root>/statistics/`: CSV-файл на год, по строке на день, и `statistics.properties`. Итоги также пишутся в `<root>/info.properties`, который читают старые версии.<!--ru-->

## Spring

${en:'A storage is a plain bean with setters and an `init()` method:', ru:'Хранилище — обычный бин с сеттерами и методом `init()`:'}

```xml
<bean id="attachments" class="com.nanolaba.filestorage.plain.FileStorage" init-method="init">
    <property name="rootDirectory" value="\${attachments.root}"/>
    <property name="createRootDirectory" value="false"/>
    <property name="trackStatistics" value="true"/>
</bean>
```

```java
@Bean(initMethod = "init")
public FileStorage attachments(@Value("\${attachments.root}") String root) {
    FileStorage storage = new FileStorage();
    storage.setRootDirectory(root);
    storage.setTrackStatistics(true);
    return storage;
}
```

`FileStorage` is `AutoCloseable`, and Spring closes such a bean with its context by itself, so no<!--en-->
`destroy-method` is needed.<!--en-->
`FileStorage` реализует `AutoCloseable`, и Spring сам закрывает такой бин вместе с контекстом, поэтому<!--ru-->
`destroy-method` не нужен.<!--ru-->

### ${en:'A file in a `@Transactional` method', ru:'Файл в методе с `@Transactional`'}

Spring commits the transaction after the method returns, so the staged file waits for it in a<!--en-->
`TransactionSynchronization`. `storage` is any `IStorage`, `jdbc` a `JdbcTemplate`; with JPA it is the same:<!--en-->
Spring фиксирует транзакцию после выхода из метода, поэтому отложенный файл ждёт её в<!--ru-->
`TransactionSynchronization`. `storage` — любой `IStorage`, `jdbc` — `JdbcTemplate`; с JPA всё так же:<!--ru-->

${widget:import(path='${examples}/SpringTransactionExample.java', region='spring-transaction', wrap='true')}

- `StorageException` is a checked exception, and Spring commits after those: without `rollbackFor` a file that could not be written leaves the other rows of the transaction behind.<!--en-->
- `StorageException` — проверяемое исключение, а после таких Spring фиксирует транзакцию: без `rollbackFor` остальные строки транзакции сохранятся, хотя файл записать не удалось.<!--ru-->
- The database commits first. If the file then cannot be renamed into its place, the caller gets the exception and the row stays; after a crash in between there is no exception either. So a row without its file is possible, rarely; a new file without its row is not.<!--en-->
- База фиксируется первой. Если после этого файл не удалось переименовать на его место, вызывающий получит исключение, а строка останется; при сбое между этими шагами не будет и исключения. Поэтому строка без файла возможна, хотя и редко, а новый файл без строки — нет.<!--ru-->
- Outside a transaction `registerSynchronization` throws an `IllegalStateException` before the insert. That is what a call of `this.attach(...)` from the same class gets, since it goes past the proxy of Spring.<!--en-->
- Вне транзакции `registerSynchronization` бросает `IllegalStateException` ещё до вставки. Так закончится и вызов `this.attach(...)` из того же класса: он идёт мимо прокси Spring.<!--ru-->

## ${en:'Moving a running application to another storage', ru:'Перевод работающего приложения на другое хранилище'}

A `FallbackStorage` stands over the new storage and the old one, so the files move while the application works:<!--en-->
from plain files to gzip or to encrypted ones, to another directory or volume, or to a storage of another kind.<!--en-->
`FallbackStorage` стоит над новым и старым хранилищами, поэтому файлы переезжают, пока приложение работает:<!--ru-->
с обычных файлов на gzip или на зашифрованные, в другой каталог, на другой том или в хранилище другого вида.<!--ru-->

${widget:import(path='${examples}/MaintenanceExample.java', region='migrate', wrap='true')}

A save goes to `primary` and deletes the old version from `previous`; a file is read from `primary`, or from<!--en-->
`previous` while it has not moved. `migrate()` copies each file, reads the copy back, compares its SHA-256 and only<!--en-->
then deletes the original. When it returns normally, the application can use `primary` alone, and the old directory<!--en-->
can be deleted, if nothing else is kept in it.<!--en-->
Сохранение идёт в `primary` и удаляет старую версию из `previous`; файл читается из `primary`, а пока он не<!--ru-->
переехал — из `previous`. `migrate()` копирует каждый файл, перечитывает копию, сверяет её SHA-256 и только потом<!--ru-->
удаляет оригинал. Когда метод завершился без ошибки, приложение может работать с одним `primary`, а старый каталог<!--ru-->
можно удалить, если в нём не лежит ничего другого.<!--ru-->

- A file that cannot be moved, say a damaged one, stays in `previous` and is still read there; the others move, and `migrate()` throws a `StorageException` at the end. After 100 failures in a row it stops at once: the disk is full or gone. An interrupt of its thread stops it between two files. Run it again to move the rest.<!--en-->
- Файл, который не удалось перенести, например повреждённый, остаётся в `previous` и по-прежнему читается оттуда; остальные переезжают, а в конце `migrate()` бросает `StorageException`. После 100 ошибок подряд он останавливается сразу: диск полон или пропал. Прерывание его потока останавливает его между двумя файлами. Чтобы перенести остальное, запустите его снова.<!--ru-->
- While the files move, only one instance in one process may change them: a change and a move of one file wait for each other inside the instance. Other processes that only read need a `FallbackStorage` over the same two storages.<!--en-->
- Пока файлы переезжают, менять их может только один экземпляр в одном процессе: изменение и перенос одного файла ждут друг друга внутри экземпляра. Другим процессам, которые только читают, нужен свой `FallbackStorage` над теми же двумя хранилищами.<!--ru-->
- The new storage needs a directory of its own. `init()` refuses two storages of one root, also under a `GzipProxyStorage` or an `EncryptedProxyStorage`: every saved file would be deleted as its own old version. It cannot tell for storages of your own.<!--en-->
- Новому хранилищу нужен отдельный каталог. `init()` отказывается от двух хранилищ с одним корнем, в том числе под `GzipProxyStorage` или `EncryptedProxyStorage`: каждый сохранённый файл удалялся бы как собственная старая версия. Для ваших собственных реализаций он этого проверить не может.<!--ru-->
- Leave `syncOnSave` of the new storage on: the original is deleted as soon as the copy is saved and checked.<!--en-->
- Не выключайте `syncOnSave` у нового хранилища: оригинал удаляется сразу после того, как копия сохранена и проверена.<!--ru-->
- `getStorageInfo()` adds up both storages. In the statistics by day a moved file counts as removed and added on the day of the move, and the history of the old storage stays with it; `PlainToGzipConverter` keeps the days.<!--en-->
- `getStorageInfo()` складывает оба хранилища. В статистике по дням переехавший файл считается удалённым и добавленным в день переезда, а история старого хранилища остаётся с ним; `PlainToGzipConverter` дни сохраняет.<!--ru-->

## ${en:'Moving a storage to gzip', ru:'Перевод хранилища на gzip'}

In place, while nothing writes to the storage; to do it without stopping the application, see the section above.<!--en-->
На месте, пока в хранилище никто не пишет; как сделать это без остановки приложения, описано в разделе выше.<!--ru-->

`PlainToGzipConverter` gzips every `.dt` file of a root into a `.gz` file next to it and deletes the<!--en-->
original; then the root is read by a `GzipProxyStorage` over a `FileStorage` with the extension `gz`:<!--en-->
`PlainToGzipConverter` сжимает каждый файл `.dt` в корне в файл `.gz` рядом с ним и удаляет оригинал;<!--ru-->
после этого корень читается через `GzipProxyStorage` поверх `FileStorage` с расширением `gz`:<!--ru-->

${widget:import(path='${examples}/MaintenanceExample.java', region='convert', wrap='true')}

Each `.gz` file appears whole or not at all and keeps the modification time of its original, so the<!--en-->
statistics keep their days; a conversion that stopped half way is finished by running it again. Run it while<!--en-->
nothing writes to the storage, and call `rebuild()` afterwards if the storage tracks statistics.<!--en-->
Каждый файл `.gz` появляется целиком или не появляется вовсе и сохраняет время изменения оригинала, поэтому<!--ru-->
статистика не теряет свои дни; прерванную конвертацию завершает повторный запуск. Запускайте её, когда<!--ru-->
в хранилище никто не пишет, а потом вызовите `rebuild()`, если хранилище ведёт статистику.<!--ru-->

## ${en:'Compatibility of the format', ru:'Совместимость формата'}

Older versions read what newer ones write, so an application can roll back the library without migrating<!--en-->
files: the directory layout, the keys of `storage.properties` (versions before 0.3.0 ignore the file) and of<!--en-->
`info.properties`, standard gzip, and sizes as decimal text stay as they are. A root written before 0.3.0<!--en-->
has no `storage.properties`: `init()` checks it against its files and then writes the file.<!--en-->
Старые версии читают то, что пишут новые, поэтому приложение может откатить библиотеку без миграции файлов:<!--ru-->
структура каталогов, ключи `storage.properties` (версии до 0.3.0 этот файл игнорируют) и `info.properties`,<!--ru-->
стандартный gzip и размеры десятичным текстом остаются прежними. У корня, записанного до 0.3.0, нет<!--ru-->
`storage.properties`: `init()` сверяет с ним файлы и после этого записывает его.<!--ru-->

A `GzipProxyStorage` that had a `filesizeStorage` before 1.1 can keep it: new sizes are not added to it, and a save<!--en-->
deletes the size it replaces, so after a rollback the older version finds no stale size there. Remove the setting<!--en-->
only together with the stored sizes: a rollback would read them again, wrong for every file replaced since. Without<!--en-->
them `size()` decompresses the files of about 4 MB and more that the older versions saved.<!--en-->
`GzipProxyStorage`, у которого до 1.1 был `filesizeStorage`, может его сохранить: новые размеры туда не<!--ru-->
добавляются, а сохранение удаляет размер заменённого файла, поэтому после отката старая версия не найдёт там<!--ru-->
устаревшего размера. Убирайте настройку только вместе с самими размерами: после отката они прочитались бы снова,<!--ru-->
неверные для каждого заменённого с тех пор файла. Без них `size()` распаковывает файлы примерно от 4 МБ,<!--ru-->
сохранённые старыми версиями.<!--ru-->

## ${en:'Logging', ru:'Логирование'}

${name} logs through [Nanolog](https://github.com/nanolaba/nanolog): `INFO` when it creates a storage,<!--en-->
`WARN` when the statistics cannot be read or written (once for a series of failures; saves never fail<!--en-->
because of statistics) and `DEBUG` for the details.<!--en-->
${name} логирует через [Nanolog](https://github.com/nanolaba/nanolog): `INFO`, когда создаёт хранилище,<!--ru-->
`WARN`, когда статистику не удаётся прочитать или записать (один раз на серию ошибок; из-за статистики<!--ru-->
сохранение никогда не падает), и `DEBUG` для подробностей.<!--ru-->

The details are off by default: the jar ships `META-INF/nanolog/levels.properties` with<!--en-->
`com.nanolaba.filestorage=INFO`, which Nanolog applies to the classes of this library only. Any setting of<!--en-->
the application wins, so `-Dnanolog.level.com.nanolaba.filestorage=DEBUG` turns them back on. An application<!--en-->
that keeps a Nanolog older than 1.4.2 ignores the file and prints them unless it sets<!--en-->
`nanolog.level.com.nanolaba.filestorage=INFO`. To pass the lines to SLF4J and so to Logback or Log4j 2, where<!--en-->
the levels are those of the backend:<!--en-->
Подробности по умолчанию выключены: в jar лежит `META-INF/nanolog/levels.properties` с<!--ru-->
`com.nanolaba.filestorage=INFO`, который Nanolog применяет только к классам этой библиотеки. Любая настройка<!--ru-->
приложения главнее, поэтому `-Dnanolog.level.com.nanolaba.filestorage=DEBUG` снова их включает. Приложение,<!--ru-->
которое оставляет Nanolog старше 1.4.2, этот файл не читает и печатает подробности, если не задаст<!--ru-->
`nanolog.level.com.nanolaba.filestorage=INFO`. Чтобы отдать строки в SLF4J, а значит в Logback или Log4j 2,<!--ru-->
где уровни задаёт уже бэкенд:<!--ru-->

```properties
# nanolog.properties on the classpath of the application, or -D options of the JVM
nanolog.logger=com.nanolaba.logging.Slf4jLogger
```

## ${en:'Thread safety', ru:'Потокобезопасность'}

Every method of every storage may be called from several threads at once. Without statistics a<!--en-->
`FileStorage` takes no lock; with them, changes of one id are serialized by a lock of that id, so different<!--en-->
ids never wait for each other. A `StagedSave` is used by one thread at a time.<!--en-->
Любой метод любого хранилища можно вызывать из нескольких потоков одновременно. Без статистики<!--ru-->
`FileStorage` не берёт блокировок; со статистикой изменения одного id упорядочивает блокировка этого id,<!--ru-->
поэтому разные id никогда не ждут друг друга. `StagedSave` используется одним потоком за раз.<!--ru-->

## ${en:'Related projects', ru:'Похожие проекты'}

Compared on 2026-12-27 with the versions in the table headers, from their documentation and sources, without running them. The upper part is about files on the local disk, which is what FileStorage is mostly for. ✅ = out of the box, ➖ = partial, ❌ = not found.<!--en-->
Сравнение от 27.12.2026 с версиями из заголовка таблицы, по документации и исходникам, без запуска. Верхняя часть — о файлах на локальном диске: в основном для них FileStorage и сделана. ✅ — есть из коробки, ➖ — частично, ❌ — не найдено.<!--ru-->

| | **FileStorage** | [x-file-storage][xfs] 2.3.0 | [OpenDAL][opendal] Java 0.51.0 | [Spring Content][sc] 3.0.17 | [temesoft/file-storage][temesoft] 1.14.0 |
|---|:-:|:-:|:-:|:-:|:-:|
| ${en:'[A failed save keeps the previous version](#durability)', ru:'[Неудачное сохранение оставляет прежнюю версию](#надёжность-записи)'} | ✅ | ❌¹ | ➖² | ❌³ | ❌⁴ |
| ${en:'[The data is forced to the disk](#durability)', ru:'[Данные принудительно пишутся на диск](#надёжность-записи)'} (`fsync`) | ✅ | ❌ | ✅⁵ | ❌ | ❌ |
| ${en:'[A file that follows a database transaction](#a-file-in-a-database-transaction-stage)', ru:'[Файл следует за транзакцией базы](#файл-в-транзакции-базы-данных-stage)'} | ✅ | ❌ | ➖⁶ | ❌ | ❌ |
| ${en:'[A hash of the saved content](#saving)', ru:'[Хеш сохранённого содержимого](#сохранение)'} | SHA-256 | ${en:'on request', ru:'по запросу'} | ❌ | ❌ | ❌ |
| ${en:'[Compression](#gzipproxystorage)', ru:'[Сжатие](#gzipproxystorage)'} | gzip | ❌ | ❌ | ❌ | ❌ |
| ${en:'[Encryption by the library](#encryptedproxystorage)', ru:'[Шифрование самой библиотекой](#encryptedproxystorage)'} | AES-GCM | ❌ | ❌ | AES-CTR⁷ | AES-GCM |
| ${en:'[Equal files stored once](#deduplicatingstorage)', ru:'[Одинаковые файлы в одном экземпляре](#deduplicatingstorage)'} | ✅ | ❌ | ❌ | ❌ | ❌ |
| ${en:'[Moving a running application to another storage](#moving-a-running-application-to-another-storage)', ru:'[Перевод работающего приложения на другое хранилище](#перевод-работающего-приложения-на-другое-хранилище)'} | ✅ | ➖⁸ | ❌ | ❌ | ❌ |
| ${en:'S3 and other clouds', ru:'S3 и другие облака'} | ❌ | ✅ | ✅ | ✅ | ✅ |
| ${en:'Reading a range', ru:'Чтение диапазона'} | ➖⁹ | ❌ | ✅ | ✅¹⁰ | ✅ |
| ${en:'What a file is found by', ru:'По чему находится файл'} | `Long` | ${en:'path', ru:'путь'} | ${en:'path', ru:'путь'} | ${en:'entity', ru:'сущность'} | ${en:'UUID, Ksuid or your own', ru:'UUID, Ksuid или свой id'} |
| ${en:'Spring Boot auto-configuration', ru:'Автоконфигурация Spring Boot'} | ❌ | ✅ | ➖¹¹ | ✅ | ✅ |
| Java | 17 | 8 | 8¹² | 17 | 17 |
| ${en:'License', ru:'Лицензия'} | Apache-2.0 | Apache-2.0 | Apache-2.0 | Apache-2.0 | GPL-3.0 |
| ${en:'Last release', ru:'Последний релиз'} | 12.2026 | 06.2025 | 12.2026 | 02.2025¹³ | 12.2026 |

¹ x-file-storage: writes straight into the target. By default every upload gets a new generated name, so there is nothing to replace; with a name of your own a failed save loses the file that was there.<!--en--><br>
¹ x-file-storage: пишет сразу в целевой файл. По умолчанию каждая загрузка получает новое сгенерированное имя, и заменять нечего; если имя задать самому, при неудачном сохранении прежний файл теряется.<!--ru--><br>
² OpenDAL: with `atomic_write_dir`, which is not set by default, it writes to a temporary file and renames it; without it the target is overwritten in place.<!--en--><br>
² OpenDAL: с `atomic_write_dir`, который по умолчанию не задан, пишет во временный файл и переименовывает его; без него целевой файл перезаписывается на месте.<!--ru--><br>
³ Spring Content: writes over the stored file; with the disposition `CreateNew` it writes the new content under a new id.<!--en--><br>
³ Spring Content: пишет поверх сохранённого файла; с режимом `CreateNew` новое содержимое записывается под новым id.<!--ru--><br>
⁴ temesoft/file-storage: refuses an id that exists; with `overwrite` it deletes the old file before it writes the new one.<!--en--><br>
⁴ temesoft/file-storage: отказывается сохранять под занятым id; с `overwrite` сначала удаляет старый файл, потом пишет новый.<!--ru--><br>
⁵ OpenDAL: the file itself; FileStorage also forces the directory after the rename, except on Windows.<!--en--><br>
⁵ OpenDAL: сам файл; FileStorage после переименования принудительно пишет и каталог, кроме Windows.<!--ru--><br>
⁶ OpenDAL: with `atomic_write_dir` a stream closed after the commit of the database, or aborted after a rollback, does the same; there is no separate step for it.<!--en--><br>
⁶ OpenDAL: с `atomic_write_dir` того же можно добиться, если закрыть поток после коммита базы, а при откате вызвать `abort()`; отдельного шага для этого нет.<!--ru--><br>
⁷ Spring Content: a key of its own for every file; CTR does not notice changed bytes, GCM does.<!--en--><br>
⁷ Spring Content: у каждого файла свой ключ; CTR не замечает изменённых байтов, GCM замечает.<!--ru--><br>
⁸ x-file-storage: copies or moves a file to another platform; going through all of them is up to your code.<!--en--><br>
⁸ x-file-storage: копирует или переносит файл на другую платформу; пройти по всем файлам должен ваш код.<!--ru--><br>
⁹ FileStorage: only the end of a file, with `readTail()`.<!--en--><br>
⁹ FileStorage: только конец файла, методом `readTail()`.<!--ru--><br>
¹⁰ Spring Content: HTTP `Range` requests, with its REST module.<!--en--><br>
¹⁰ Spring Content: HTTP-запросы с `Range`, в модуле REST.<!--ru--><br>
¹¹ OpenDAL: a starter is in its repository, but not on Maven Central.<!--en--><br>
¹¹ OpenDAL: стартер есть в репозитории, но не в Maven Central.<!--ru--><br>
¹² OpenDAL: written in Rust, so a native library for every platform is needed.<!--en--><br>
¹² OpenDAL: написан на Rust, поэтому для каждой платформы нужна нативная библиотека.<!--ru--><br>
¹³ Spring Content: its repository is archived.<!--en-->
¹³ Spring Content: репозиторий в архиве.<!--ru-->

${en:'Which one to take:', ru:'Какую взять:'}

- **${en:'Files in a cloud', ru:'Файлы в облаке'}:** ${en:'x-file-storage for many clouds and protocols, Chinese ones above all, with thumbnails and presigned URLs (its documentation is in Chinese), OpenDAL for S3, GCS, Azure and many other services.', ru:'x-file-storage — много облаков и протоколов, прежде всего китайских, с миниатюрами и подписанными ссылками (документация на китайском); OpenDAL — S3, GCS, Azure и многие другие сервисы.'}
- **${en:'Ids that are not numbers, or ranges', ru:'Нечисловые id или диапазоны'}:** ${en:'temesoft/file-storage, if the GPL suits you.', ru:'temesoft/file-storage, если подходит GPL.'}
- **${en:'Files on the disk of a server, by the id of a database row', ru:'Файлы на диске сервера, по id строки в базе'}:** ${en:'this is what FileStorage is for: a save that fails, a transaction that rolls back or a power loss should not leave you without a file or with a half of it.', ru:'для этого и сделана FileStorage: неудачное сохранение, откат транзакции или отключение питания не должны оставить вас без файла или с его половиной.'}

[xfs]: https://github.com/dromara/x-file-storage
[opendal]: https://github.com/apache/opendal
[sc]: https://github.com/paulcwarren/spring-content
[temesoft]: https://github.com/temesoft/file-storage

## ${en:'Building from source', ru:'Сборка из исходников'}

```
mvn test                         # the tests and the mutation analysis, which fails below 100%
mvn test -Dpit.skip=true         # the tests only
mvn verify -Dgpg.skip=true       # the jars, with Javadoc that fails on a missing comment
```

${en:'JDK 17 or newer. See [CONTRIBUTING.md](CONTRIBUTING.md).', ru:'Нужен JDK 17 или новее. См. [CONTRIBUTING.ru.md](CONTRIBUTING.ru.md).'}

## Changelog

${widget:if(cond='endsWith(${devVersion}, -SNAPSHOT)')}
**${pom.version}** (${en:'in development', ru:'в разработке'})

- ${en:'`PackStorage` keeps many small files in a few large ones, and `PackExport` takes them out of a backup.', ru:'`PackStorage` хранит множество небольших файлов в нескольких больших, а `PackExport` достаёт их из резервной копии.'}
- ${en:'`ReadOnlyPackStorage` reads a `PackStorage` while another process writes it.', ru:'`ReadOnlyPackStorage` читает `PackStorage`, пока в него пишет другой процесс.'}
- ${en:'`JdbcStorage` keeps small files in a table of a database, where they can follow the transaction of the application by themselves.', ru:'`JdbcStorage` хранит небольшие файлы в таблице базы данных, где они могут сами следовать за транзакцией приложения.'}
- ${en:'Fixed: on Windows a `FileStorage` could fail to read a file, or not find it, at the moment a save replaced it; `size()` could then return 0 and `isExists()` `false`.', ru:'Исправлено: в Windows `FileStorage` мог не прочитать или не найти файл в тот миг, когда сохранение его заменяло; `size()` мог тогда вернуть 0, а `isExists()` — `false`.'}

${widget:endIf}
**1.1**

- ${en:'`GzipProxyStorage.size()` reads the size from the end of the stored file and needs no `filesizeStorage`, which used to be one more file for every stored one. It is still used for the large files of older versions.', ru:'`GzipProxyStorage.size()` читает размер из конца сохранённого файла, и `filesizeStorage` — ещё по файлу на каждый сохранённый — больше не нужен. Он по-прежнему используется для больших файлов старых версий.'}
- ${en:'`EncryptedProxyStorage` keeps the files encrypted in another storage, with AES-256-GCM and a change of the key.', ru:'`EncryptedProxyStorage` хранит файлы в другом хранилище зашифрованными, через AES-256-GCM, с возможностью сменить ключ.'}
- ${en:'Fixed: on Windows `rebuild()` could leave out files saved within 16 ms before it, until the next recount.', ru:'Исправлено: в Windows `rebuild()` мог не посчитать файлы, сохранённые не раньше чем за 16 мс до него, до следующего пересчёта.'}
- ${en:'`FallbackStorage` moves a running application from one storage to another: it saves to the new one, reads both, and `migrate()` moves the files.', ru:'`FallbackStorage` переводит работающее приложение с одного хранилища на другое: сохраняет в новое, читает из обоих, а `migrate()` переносит файлы.'}
- ${en:'`DeduplicatingStorage` stores equal files once.', ru:'`DeduplicatingStorage` хранит одинаковые файлы один раз.'}
- ${en:'`RecordStorage` keeps tiny values, such as hashes, as records in a few large files instead of a file for each.', ru:'`RecordStorage` хранит крошечные значения, например хеши, записями в нескольких больших файлах, а не по файлу на каждое.'}
- ${en:'`IStorage.readTail()` reads the end of a file with its size.', ru:'`IStorage.readTail()` читает конец файла вместе с его размером.'}

**1.0.0**

- ${en:'Logging through Nanolog 1.4.2 instead of `System.Logger`; the `DEBUG` lines of the library are off unless the application turns them on.', ru:'Логирование через Nanolog 1.4.2 вместо `System.Logger`; строки `DEBUG` библиотеки выключены, пока приложение их не включит.'}
- ${en:'Published to Maven Central, with a README in English and Russian, Javadoc on every public member and 100% mutation coverage.', ru:'Публикация в Maven Central, README на английском и русском, Javadoc для каждого публичного элемента и 100% покрытие мутационными тестами.'}
- ${en:'Fixed: with `skipIncompressible`, `GzipProxyStorage` still compressed the first buffer of an incompressible file at the configured level; it is now stored like the rest of the file. The files were standard gzip either way, only CPU time was lost.', ru:'Исправлено: с `skipIncompressible` `GzipProxyStorage` всё же сжимал первый буфер несжимаемого файла на заданном уровне; теперь он сохраняется без сжатия, как и остальной файл. Файлы и раньше были стандартным gzip, терялось только время процессора.'}
- ${en:'`FileStorage.getFileForId()` and `serializeId()` throw `NullPointerException` for a `null` id, as every method of a storage does, instead of giving the path `<root>/nul/l.dt`.', ru:'`FileStorage.getFileForId()` и `serializeId()` бросают `NullPointerException` для id, равного `null`, как и все методы хранилища, а не возвращают путь `<root>/nul/l.dt`.'}

**0.4.0**

- ${en:'Statistics by day: files and bytes added and removed, totals and the free space of the volume, kept in `statistics/`, with daily walks of the tree. Off by default; a tracking `FileStorage` must be closed.', ru:'Статистика по дням: добавленные и удалённые файлы и байты, итоги и свободное место на томе, хранится в `statistics/`, с ежедневными обходами дерева. По умолчанию выключена; `FileStorage` со статистикой нужно закрывать.'}
- ${en:'`ReadOnlyFileStorage` opens the storage of another application without changing it.', ru:'`ReadOnlyFileStorage` открывает хранилище другого приложения, ничего в нём не меняя.'}
- ${en:'Walks and `forEachId()` skip directories whose names are not digits, so a storage nested in the root is left alone.', ru:'Обходы и `forEachId()` пропускают каталоги, имена которых не состоят из цифр, поэтому вложенное в корень хранилище не затрагивается.'}

**0.3.0**

- ${en:'`stage()`, `write()` and `forEachId()`; the SHA-256 of every save; `StorageFileNotFoundException` for a missing file.', ru:'`stage()`, `write()` и `forEachId()`; SHA-256 каждого сохранения; `StorageFileNotFoundException` для отсутствующего файла.'}
- ${en:'`FileStorage` forces saved files to the disk, keeps its layout in `storage.properties`, refuses a root set up differently and cleans up after cut off saves.', ru:'`FileStorage` сбрасывает сохранённые файлы на диск, записывает свою структуру в `storage.properties`, отказывается открыть корень с другой структурой и убирает остатки прерванных сохранений.'}
- ${en:'`GzipProxyStorage` stores incompressible files without compressing and drops a kept size before it replaces the file.', ru:'`GzipProxyStorage` сохраняет несжимаемые файлы без сжатия и удаляет записанный размер перед заменой файла.'}

**0.2.0** — ${en:'Java 17, no dependencies at run time.', ru:'Java 17, без зависимостей во время выполнения.'}

**0.1.7** — ${en:'`GzipProxyStorage` keeps the size of the original file, not of the compressed one.', ru:'`GzipProxyStorage` записывает размер исходного файла, а не сжатого.'}

## ${en:'License', ru:'Лицензия'}

[Apache License 2.0](LICENSE)
