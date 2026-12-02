# Статистика хранилища по дням и ReadOnlyFileStorage — план реализации

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** История занятого места по дням (с удалёнными файлами), дата создания хранилища, статистика без
ввода-вывода на пути сохранения и выключенная по умолчанию; `ReadOnlyFileStorage` для читателей чужих хранилищ;
переход sudexpa2 и sudexpa.workflow на версию 0.4.0.

**Architecture:** Общая модель дней (`util.DayRecord`, `util.DayChanges`, `util.DayHistory`) считает первичные
величины `kept`/`gone`/`removed`/`volume` и выводит из них `DayInfo`. `MemoryStorage` держит её в памяти.
`FileStorage` при включённой статистике копит изменения в памяти, фоновый поток `FileStorageInfo` сбрасывает их в
`<root>/statistics/` (`plain.StatisticsFiles`: CSV по годам, `statistics.properties`, замки), а обход `rebuild()`
заменяет `kept` измеренным по датам файлов.

**Tech Stack:** Java 17 (release 17), без зависимостей; JUnit 5; Maven.

**Spec:** `docs/superpowers/specs/2026-12-02-storage-statistics-design.md` — исполнитель читает её вместе с планом.

## Global Constraints

- `maven.compiler.release` остаётся 17; зависимостей во время выполнения нет.
- Сборка (Git Bash): `export JAVA_HOME="/c/Program Files/Java/jdk-17.0.2"`;
  `MVN="/c/Program Files/JetBrains/IntelliJ IDEA 2026.2.3/plugins/maven-plugin/lib/maven3/bin/mvn"`; все тесты —
  `"$MVN" -q test` (около 40 с), один класс — `"$MVN" -q test -Dtest=<Class>`.
- Коммит: перед ним `git branch --show-current`; только свои пути, `git commit -- <пути>`; сообщения в этом
  репозитории — по-английски: тема, пустая строка, тело «зачем»; в конце `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
  В sudexpa2, sudexpa.workflow и nanolaba-wicket-framework сообщения — по-русски. `git push` и `mvn deploy` — нет.
- Статистика никогда не ломает `save`/`stage`/`write`/`delete`/`init()`: сбои — в `System.Logger`
  (`System.getLogger(<класс>.getName())`), не исключения.
- Ключи `info.properties` не меняются: `size`, `totalsize`, `lastUpdate` (формат `dd.MM.yyyy HH:mm:ss`).
- Заголовок CSV дословно:
  `date;added_files;added_bytes;removed_files;removed_bytes;files;bytes;volume_total;volume_free;exact;kept_files;kept_bytes;gone_files;gone_bytes`.
- Значения по умолчанию: `trackStatistics=false`; `statisticsFlushInterval` 5 с; `rebuildTime` 03:00;
  `statisticsZone` — `ZoneId.systemDefault()`; замер тома — при смене дня или раз в час; задержка обхода после
  `init()` — 1 минута; автоматический обход — не чаще раза в 20 часов на корень.
- `volumeTotal`/`volumeFree` без замера — `-1`. Производные величины `DayInfo` не бывают отрицательными.

## Решения плана, уточняющие спецификацию

1. «`info.properties` новее последнего сброса» определяется не по времени файла (в тестах часы подменены), а по
   числам: `statistics.properties` хранит `infoFiles`/`infoBytes`, записанные последним сбросом; если в
   `info.properties` другие числа — его писала версия без этой статистики.
2. «Не чаще раза в сутки» — промежуток 20 часов: ежедневный обход в 03:00 не пропускает сам себя из-за дрожания
   таймера. Автоматический обход «застолбляет» себя, записывая `lastRebuild` = начало обхода под замком до прохода.
3. `rebuildTime = null` выключает все автоматические обходы, в том числе после `init()`.
4. Обход больше не заходит в `statistics/`, поэтому её временные файлы удаляет `StatisticsFiles` под своим замком
   (там пишут только под замком, значит любой `*.tmp` — брошенный).
5. До первого обхода итоги — «начальный остаток» (`openingFiles`/`openingBytes` из старого `info.properties`) плюс
   `Σ kept`; обход обнуляет остаток. Так `info.properties` не перезаписывается одной суммой `kept`.
6. Обход пропускает только файлы, сохранённые во время самого обхода (дата между его началом и моментом посещения), а
   не все «не раньше начала»: иначе файл с датой из будущего не попал бы в итоги никогда.

## Review Focus

1. Файл с датой изменения в будущем (сбитые часы, копия с другой машины) — обход считает его сегодняшним, а не днём
   из будущего. Тест — в задаче 4.
2. Отрицательные id: каталог `-12` — часть раскладки; обход и `forEachId()` не должны принять его за чужой. Тест —
   в задаче 4.
3. Хранилище 0.3.0 с `info.properties`, но без `statistics/`: до первого обхода итоги равны старым, а не нулю. Тест —
   в задаче 4.
4. `close()` дважды и сохранение после `close()` — без исключений. Тест — в задаче 4.
5. Переход на летнее время между запусками ежедневного обхода — задержка до 03:00 считается по зоне, а не плюс 24
   часа. Тест — в задаче 5.

---

### Task 1: Модель дней

**Files:**
- Create: `src/main/java/com/nanolaba/filestorage/DayInfo.java`
- Create: `src/main/java/com/nanolaba/filestorage/util/DayRecord.java`
- Create: `src/main/java/com/nanolaba/filestorage/util/DayChanges.java`
- Create: `src/main/java/com/nanolaba/filestorage/util/DayHistory.java`
- Test: `src/test/java/com/nanolaba/filestorage/util/DayHistoryTest.java`

**Interfaces:**
- Produces:
  - `public record DayInfo(LocalDate date, long addedFiles, long addedBytes, long removedFiles, long removedBytes, long files, long bytes, long volumeTotal, long volumeFree, boolean exact)` — поля и комментарии как в спецификации.
  - `public record DayRecord(long keptFiles, long keptBytes, long goneFiles, long goneBytes, long removedFiles, long removedBytes, long volumeTotal, long volumeFree)`; `static final DayRecord EMPTY` (счётчики 0, том −1); `DayRecord plus(DayRecord delta)` — счётчики складываются, том берётся из `delta`, если `delta.volumeTotal() >= 0`, иначе свой; `DayRecord withKept(long files, long bytes)`.
  - `public final class DayChanges` (не потокобезопасен): `void saved(LocalDate day, long bytes)` — `kept(day) += (1, bytes)`; `void removed(LocalDate today, LocalDate versionDay, long bytes)` — `kept(versionDay) −= (1, bytes)`, `gone(versionDay) += (1, bytes)`, `removed(today) += (1, bytes)`; `void volume(LocalDate day, long total, long free)`; `void addAll(DayChanges other)`; `boolean isEmpty()`; `SortedMap<LocalDate, DayRecord> days()` (неизменяемый вид).
  - `public final class DayHistory` (не потокобезопасен): `DayHistory(Instant created, LocalDate firstExactDay, ZoneId zone)` (`firstExactDay == null` — точных дней нет); `Instant created()`; `void lowerCreated(Instant earliest)`; `LocalDate firstExactDay()`; `ZoneId zone()`; `long openingFiles()`, `long openingBytes()`, `void setOpening(long files, long bytes)`; `SortedMap<LocalDate, DayRecord> days()`; `void put(LocalDate day, DayRecord record)`; `void apply(DayChanges changes)`; `void replaceKept(DayChanges measured, DayChanges sinceWalk)` — `kept(D) := measured.kept(D) + sinceWalk.kept(D)` для всех дней, `gone`/`removed`/`volume` не трогаются, остаток обнуляется; `long files(DayChanges pending)`, `long bytes(DayChanges pending)` — остаток + `Σ kept` с учётом `pending`; `List<DayInfo> days(LocalDate from, LocalDate to, LocalDate today, DayChanges pending)`; `DayHistory copy()`.

- [ ] **Step 1: Написать падающие тесты `DayHistoryTest`**

Дни: `D1 = 2026-03-01`, `D2 = D1+1`, `D3 = D1+2`, зона `UTC`, `created = D1T09:00Z`, `firstExactDay = D2`.

```java
@Test void addedIsKeptPlusGoneAndPastDaysStayAsTheyWere() {
    // D1: saved 5 B; D2: version of D1 removed (replaced), saved 2 B and 3 B; D3: the 3 B file of D2 removed
    List<DayInfo> days = history.days(D1, D3, D3, new DayChanges());
    assertEquals(new DayInfo(D1, 1, 5, 0, 0, 1, 5, -1, -1, false), days.get(0));
    assertEquals(new DayInfo(D2, 2, 5, 1, 5, 2, 5, -1, -1, true), days.get(1));
    assertEquals(new DayInfo(D3, 0, 0, 1, 3, 1, 2, -1, -1, true), days.get(2));
}
@Test void everyDayFromCreationToTodayIsListed()   // created D1, changes only on D1, today D1+4: 5 entries, the last ones carry files/bytes of D1
@Test void theRangeIsCutToCreationAndToday()       // days(D1.minusDays(10), D3.plusDays(10), D3, ..) starts at D1, ends at D3
@Test void daysBeforeFromStillCountInTheTotals()   // days(D3, D3, D3, ..).get(0).files() == 1
@Test void pendingChangesAreIncluded()             // pending.saved(D3, 7): D3 addedFiles 1, files 2, history.files(pending) == 2
@Test void theOpeningBalanceCountsUntilTheWalk()   // setOpening(10, 100): files(D1) == 11; replaceKept(..) → opening 0
@Test void replaceKeptKeepsGoneAndRemoved()        // after replaceKept(measured with D1 kept 0, D2 kept 1/2): D2 removedFiles still 1, D1 addedFiles == goneFiles of D1
@Test void derivedValuesAreNeverNegative()         // removed(D1, D1, 9) without any save: files() == 0, bytes() == 0, addedFiles() >= 0
@Test void theLastVolumeMeasureOfADayIsKept()      // volume(D1, 100, 40) then volume(D1, 100, 30): volumeFree 30; a day without measure: -1
@Test void createdOnlyMovesBack()                  // lowerCreated(later) keeps created; lowerCreated(earlier) moves it
```

- [ ] **Step 2: Запустить — тесты не компилируются**

Run: `"$MVN" -q test -Dtest=DayHistoryTest` — Expected: FAIL (классов нет).

- [ ] **Step 3: Реализовать `DayInfo`, `DayRecord`, `DayChanges`, `DayHistory`**

`DayChanges` и `DayHistory` держат `TreeMap<LocalDate, DayRecord>`. `days(...)`: копия истории с применённым
`pending`; проход от самого раннего дня (ключа или дня `created`) до `min(to, today)` с нарастающими
`files = opening + Σ(added − removed)` и так же байтами; в ответ попадают дни от `max(from, день created)`; день без
записи — `EMPTY`; `exact = firstExactDay != null && !day.isBefore(firstExactDay)`; `added` и итоги обрезаются снизу
нулём. Javadoc классов `util` — «для хранилищ этой библиотеки; не часть их API», как у `IdLocks`.

- [ ] **Step 4: Запустить — проходят**

Run: `"$MVN" -q test -Dtest=DayHistoryTest` — Expected: PASS.

- [ ] **Step 5: Коммит** — `Day history model counts kept, gone and removed versions per day`.

---

### Task 2: Новый IStorageInfo и MemoryStorage

**Files:**
- Modify: `src/main/java/com/nanolaba/filestorage/IStorageInfo.java`
- Modify: `src/main/java/com/nanolaba/filestorage/memory/MemoryStorage.java`
- Modify (временно): `src/main/java/com/nanolaba/filestorage/plain/FileStorageInfo.java` — новые методы с пустыми ответами, задача 4 переписывает класс
- Create: `src/test/java/com/nanolaba/filestorage/TestClock.java`
- Modify: `src/test/java/com/nanolaba/filestorage/AbstractStorageTest.java`, `src/test/java/com/nanolaba/filestorage/memory/MemoryStorageTest.java`

**Interfaces:**
- Consumes: Task 1.
- Produces:
  - `IStorageInfo`: `long getFileCount()`, `long getTotalSize()`, `Instant getCreated()`, `Instant getLastRebuild()`, `List<DayInfo> getDays(LocalDate from, LocalDate to)` — все `throws StorageException`; `ZoneId getZone()`. Javadoc — из спецификации.
  - `MemoryStorage.setClock(Clock clock)` (по умолчанию `Clock.systemDefaultZone()`); зона — `clock.getZone()`; `getCreated()` — момент создания объекта; `getLastRebuild()` — `null`; все дни точные (`firstExactDay` = день создания).
  - Тестовый `public final class TestClock extends Clock`: `TestClock(Instant start, ZoneId zone)`, `void set(Instant)`, `void advance(Duration)`.
  - `AbstractStorageTest`: `protected boolean tracksStatistics()` — по умолчанию `true`.

- [ ] **Step 1: Падающие тесты**

В `AbstractStorageTest`:
```java
@Test void theDaysAddUpToTheStoredFiles() throws Exception {
    assumeTrue(tracksStatistics());
    storage.save(1L, bytes("12345")); storage.save(2L, bytes("123"));
    storage.save(1L, bytes("12"));    storage.delete(2L);
    IStorageInfo info = storage.getStorageInfo();
    List<DayInfo> days = info.getDays(LocalDate.MIN, LocalDate.MAX);
    assertEquals(3L, days.stream().mapToLong(DayInfo::addedFiles).sum());
    assertEquals(2L, days.stream().mapToLong(DayInfo::removedFiles).sum());
    assertEquals(info.getFileCount(), days.get(days.size() - 1).files());
    assertEquals(info.getTotalSize(), days.get(days.size() - 1).bytes());
}
```
В `GzipProxyFileStorageTest` и `GzipProxyFileStorageWithFilesizeStorageTest` — `tracksStatistics()` → `false`
(исходное `FileStorage` там без статистики).
В `MemoryStorageTest` с `TestClock` (`2026-03-01T10:00Z`, `UTC`): `eachDayCountsItsSavesReplacementsAndDeletes` —
сценарий из задачи 1 (день 1: сохранить 1 = 5 Б; день 2: заменить 1 на 2 Б, сохранить 2 = 3 Б; день 3: удалить 2),
ожидаемые `DayInfo` те же, но `exact` везде `true`; `theCreationTimeIsWhenTheStorageWasMade` — `getCreated()` равен
времени часов при создании.

- [ ] **Step 2: Запустить** — `"$MVN" -q test -Dtest='MemoryStorageTest,GzipProxyMemoryStorageTest'` — Expected: FAIL (компиляция).

- [ ] **Step 3: Реализовать**

`MemoryStorage`: значения карты — `Entry(byte[] data, LocalDate day)`; внутри `compute` для `commit`/`delete` —
одноразовый `DayChanges` с `saved(...)`/`removed(...)` и `history.apply(...)` под `synchronized (history)`; методы
`IStorageInfo` читают историю под тем же замком. Поле `totalSize` убирается — итоги из истории. Старый
`FileStorageInfo`: новые методы возвращают `null`/`List.of()`/`ZoneId.systemDefault()` — заглушка до задачи 4;
поэтому `FileStorageTest` пока переопределяет `tracksStatistics()` → `false` (задача 4 убирает это).

- [ ] **Step 4: Запустить всё** — `"$MVN" -q test` — Expected: PASS.

- [ ] **Step 5: Коммит** — `IStorageInfo reports the creation time and a history by day`.

---

### Task 3: Файлы статистики

**Files:**
- Create: `src/main/java/com/nanolaba/filestorage/plain/StatisticsFiles.java`
- Create: `src/main/java/com/nanolaba/filestorage/plain/StoredStatistics.java`
- Test: `src/test/java/com/nanolaba/filestorage/plain/StatisticsFilesTest.java`

**Interfaces:**
- Consumes: Task 1 (`DayHistory`, `DayRecord`).
- Produces (всё package-private):
  - `final class StoredStatistics` — изменяемые поля: `DayHistory history`, `Instant trackingSince`, `Instant lastRebuild`, `Instant lastFlush`, `long generation`, `long infoFiles`, `long infoBytes`, `boolean damaged`.
  - `final class StatisticsFiles`: константы `DIRECTORY = "statistics"`, `PROPERTIES = "statistics.properties"`, `LOCK = "statistics.lock"`, `INFO = "info.properties"`; `StatisticsFiles(Path root)`; `<T> T locked(Locked<T> action) throws IOException` — замок в памяти процесса на нормализованный абсолютный корень (статическая `ConcurrentHashMap<Path, ReentrantLock>`) и `FileChannel.lock()` на `statistics/statistics.lock`; `interface Locked<T> { T run() throws IOException; }`; `StoredStatistics read(ZoneId zone) throws IOException` — `null`, если нет `statistics.properties`; `void write(StoredStatistics stored, Set<Integer> years, LocalDate today) throws IOException` — CSV выбранных лет, затем `info.properties`, затем `statistics.properties` с `generation + 1`; `long generation() throws IOException` (−1, если файла нет); `long[] readInfoProperties() throws IOException` — `{size, totalsize}` или `null`; `void deleteTemporaryFiles() throws IOException`.
- Формат: `statistics.properties` — ключи `created`, `trackingSince`, `lastRebuild`, `lastFlush` (ISO-8601 `Instant`), `zone`, `generation`, `openingFiles`, `openingBytes`, `infoFiles`, `infoBytes`. CSV `<YYYY>.csv` — заголовок из Global Constraints, по строке на каждый день года в пределах `[день created, today]`, дата `yyyy-MM-dd`, `exact` — `true`/`false`; читаются только первичные столбцы. Запись — во временный файл `<name>.<n>.tmp` рядом и `AtomicMove.replace`. `info.properties` — `Properties.store` с ключами `size`, `totalsize`, `lastUpdate`.

- [ ] **Step 1: Падающие тесты `StatisticsFilesTest`**

```java
@Test void historyIsWrittenAndReadBack()            // все поля StoredStatistics и дни двух лет совпадают после write/read
@Test void eachYearHasItsOwnFileWithTheHeader()     // created 2025-12-30, today 2026-01-02: 2025.csv с 2 строками дней, 2026.csv с 2; первая строка — заголовок дословно; разделитель ';'
@Test void onlyTheGivenYearsAreRewritten()          // write(..., Set.of(2026), ..): содержимое 2025.csv не изменилось
@Test void derivedColumnsAreWrittenForPeople()      // строка дня: added_files = kept+gone, files — нарастающий итог
@Test void aDamagedRowIsSkippedAndReported()        // строка "2026-01-01;x;..." → дня нет в истории, damaged == true, read не бросает
@Test void infoPropertiesKeepTheKeysOfEarlierVersions() // Properties.load: Long.parseLong(size/totalsize) == итогам, lastUpdate соответствует dd.MM.yyyy HH:mm:ss
@Test void instancesOfOneProcessShareTheLock()      // два StatisticsFiles на один корень, вложенные locked из двух потоков: второй ждёт, OverlappingFileLockException нет
@Test void temporaryFilesAreDeleted()               // statistics/2026.csv.1a.tmp и statistics.properties.2b.tmp удалены deleteTemporaryFiles()
```

- [ ] **Step 2: Запустить** — `"$MVN" -q test -Dtest=StatisticsFilesTest` — Expected: FAIL.
- [ ] **Step 3: Реализовать `StoredStatistics` и `StatisticsFiles`** — по Interfaces; содержимое файлов при чтении не бросает исключений: непонятное значение или строка пропускаются и ставят `damaged`.
- [ ] **Step 4: Запустить** — Expected: PASS.
- [ ] **Step 5: Коммит** — `Statistics are kept as yearly CSV files under a shared lock`.

---

### Task 4: Учёт в FileStorage, сброс и обход

**Files:**
- Rewrite: `src/main/java/com/nanolaba/filestorage/plain/FileStorageInfo.java`
- Modify: `src/main/java/com/nanolaba/filestorage/plain/FileStorage.java`, `src/main/java/com/nanolaba/filestorage/IStorage.java` (Javadoc `rebuild()`)
- Create: `src/test/java/com/nanolaba/filestorage/plain/FileStorageStatisticsTest.java`
- Modify: `src/test/java/com/nanolaba/filestorage/plain/FileStorageTest.java`

**Interfaces:**
- Consumes: Tasks 1–3.
- Produces:
  - `public class FileStorageInfo implements IStorageInfo, AutoCloseable`; константы `PROPERTY_FILE_COUNT = "size"`, `PROPERTY_TOTAL_SIZE = "totalsize"`, `PROPERTY_LAST_UPDATE = "lastUpdate"`. Package-private: `FileStorageInfo(Path root, Clock clock, ZoneId zone)` — без учёта: каждый метод `IStorageInfo` читает диск (`StatisticsFiles.read`; без `statistics/` — итоги из `info.properties`, дни пустые, `getCreated()` — время создания корня); `void startTracking(Duration flushInterval, LocalTime rebuildTime, Rebuilder rebuilder)` — загрузка или создание статистики, запуск потока-демона `filestorage-statistics <root>`; `void saved(long bytes, BasicFileAttributes previous)` и `void deleted(BasicFileAttributes previous)` — только память; `Instant beginRebuild()`, `void finishRebuild(Instant walkStart, DayChanges measured, Instant earliest) throws StorageException`, `void abortRebuild()`; `void flush()`; `public void close()`; `interface Rebuilder { void rebuild() throws StorageException; }`.
  - `FileStorage implements IStorage, AutoCloseable`: `close()`; сеттеры и геттеры `setClock(Clock)` (по умолчанию `Clock.systemUTC()`), `setStatisticsZone(ZoneId)`, `setStatisticsFlushInterval(Duration)` (положительный, иначе `IllegalArgumentException`), `setRebuildTime(LocalTime)` (`null` допустим); `trackStatistics` по умолчанию `false`; package-private `boolean readOnly()` → `false` (для задачи 6); `getStorageInfo()` по-прежнему возвращает `IStorageInfo` (тесты приводят к `FileStorageInfo`); `createFileStorage()` удаляется.

- [ ] **Step 1: Падающие тесты `FileStorageStatisticsTest`**

Помощники в тесте (package-private static, ими пользуются `FileStorageTest` и `ReadOnlyFileStorageTest`):
`tracked(Path root, Clock clock)` — `trackStatistics=true`, интервал сброса 1 час, `rebuildTime=null`, зона `UTC`,
`init()`; `saveAt(storage, id, text, clock)` — `save`, затем `Files.setLastModifiedTime(<файл>, clock.instant())`:
дата файла — его день, как в работе с настоящими часами; `info(storage)` — `(FileStorageInfo)
storage.getStorageInfo()` для `flush()`. `TestClock` в сценариях начинается с `Instant.now()` и идёт вперёд: день 1 —
сегодня, чтобы время создания корня не оказалось позже дней сценария.

```java
@Test void statisticsAreOffByDefault()          // new FileStorage, init, save, delete: нет info.properties и statistics/, нет живого потока с именем "filestorage-statistics"
@Test void eachDayCountsItsSavesReplacementsAndDeletes() // сценарий задачи 1 через saveAt и delete с clock.advance(1 день); ожидаемые DayInfo как там, exact: false, true, true
@Test void aSaveWritesNothingUntilTheFlush()    // после saveAt нет statistics/ и info.properties; flush() — оба есть
@Test void theStatisticsSurviveARestart()       // saveAt, close(); новый tracked на том же корне: те же getDays и итоги
@Test void aSaveDoesNotWaitForAFlush()          // тест держит new StatisticsFiles(root).locked(...), другой поток зовёт flush() и ждёт замка; assertTimeoutPreemptively(2 с, save)
@Test void twoInstancesAddUpTheirChanges()      // A и B tracked на одном корне; A сохраняет 1, B — 2; оба flush(); новый C: getFileCount() == 2
@Test void unflushedChangesAreLostAndTheWalkRestoresTheTotals() // A сохраняет 3 файла без flush и брошен; B tracked: rebuild(): getFileCount() == 3
@Test void theWalkRestoresDaysFromFileDates()   // файлы записаны мимо хранилища с датами D1, D1, D3; tracked с часами D5; rebuild(): addedFiles 2,0,1 на D1..D3; exact false; getCreated() == дата раннего файла
@Test void theWalkCorrectsTheTotalsAndKeepsTheRemovals() // saveAt 1 и 2; день 2: delete(1) и Files.delete файла 2; rebuild(): files 0 сегодня, removedFiles сегодня 1
@Test void theWalkSkipsDirectoriesOutsideTheLayout()     // filesizes/123/4.dt и statistics/5.dt не считаются; forEachId их не выдаёт
@Test void aFileFromTheFutureCountsToday()       // Review Focus 1: дата файла — завтра; после rebuild() он в addedFiles сегодня, завтрашнего дня нет
@Test void negativeIdsArePartOfTheLayout()       // Review Focus 2: saveAt(-1234); flush; rebuild(): getFileCount() == 1; forEachId выдаёт -1234
@Test void anOldStorageKeepsItsTotalsUntilTheWalk() // Review Focus 3: info.properties size=7,totalsize=70, нет statistics/: tracked getFileCount() == 7, после saveAt — 8
@Test void closeTwiceAndSaveAfterCloseDontFail()  // Review Focus 4
@Test void aFailedFlushKeepsTheChangesForTheNext() // statistics — обычный файл: saveAt и flush() без исключений, getFileCount() == 1; файл убран, flush(): statistics/ записана
@Test void aDamagedHistoryDoesNotBreakInit()      // мусор в statistics/2026.csv: init() проходит; rebuild() — итоги верные
@Test void theVolumeIsMeasuredOnFlush()           // после flush сегодня volumeTotal > 0, volumeFree >= 0
@Test void withoutTrackingTheInfoIsReadFromTheDisk() // A tracked сохраняет и flush; B по умолчанию: getFileCount() как у A; B.save не меняет его
```

- [ ] **Step 2: Запустить** — `"$MVN" -q test -Dtest=FileStorageStatisticsTest` — Expected: FAIL.

- [ ] **Step 3: Переписать `FileStorageInfo`**

Учёт — в `synchronized` на поле-замке: `pending` и, пока идёт обход, `sinceWalk` (`DayChanges`). День новой версии —
`LocalDate.ofInstant(clock.instant(), zone)`; день старой — по `previous.lastModifiedTime()`, не позже сегодняшнего.
`flush()`: обменять `pending` на пустой; замерить том (`Files.getFileStore(root)`), если сменился день или прошёл
час с прошлого замера; под `StatisticsFiles.locked`: перечитать файлы, если `generation()` отличается от известного,
применить изменения, записать затронутые годы (дни изменений и текущий), `lastFlush`, `infoFiles`/`infoBytes`; при
`IOException` — вернуть изменения в `pending` и одно предупреждение на серию сбоев. `startTracking`: под замком —
прочитать или создать в памяти (`created` — более раннее из времени создания корня и `clock.instant()`;
`trackingSince` — `clock.instant()`; остаток — из `info.properties`); на диск до первого сброса ничего не пишется.
Если при сбросе файл уже есть (другой экземпляр успел первым), записанные `created` (берётся более раннее),
`trackingSince` и остаток главнее своих. Затем `ScheduledThreadPoolExecutor(1)` с потоком-демоном, сброс с
фиксированной задержкой `flushInterval`. Ошибки загрузки — в журнал, учёт идёт в памяти. `firstExactDay` = день
`trackingSince` + 1.
`finishRebuild`: под замком — перечитать, `history.replaceKept(measured, sinceWalk)`, `lowerCreated(earliest)`,
`lastRebuild = walkStart`, `deleteTemporaryFiles()`, записать все годы. Без учёта `finishRebuild` работает так же, но
читает и пишет только диск. `close()`: остановить исполнитель, затем `flush()`; повторно — ничего.

- [ ] **Step 4: Изменить `FileStorage`**

`init()`: при отсутствующем корне и `createRootDirectory` — `Files.createDirectories(root)` (раньше это делал
конструктор `FileStorageInfo`); при `trackStatistics` — `startTracking(...)`. `Staged.commit()` и `delete()` при
учёте: под `locks.withLock(id, ...)` — `Files.readAttributes(file, BasicFileAttributes.class)` или `null`, перенос или
удаление, затем `info.saved(length, previous)` / `info.deleted(previous)`. `updateStatistics` и `sizeOrMinusOne` в
учёте больше не нужны. `rebuild()`: под статическим замком обходов на корень (`ReentrantLock` в
`ConcurrentHashMap<Path, ReentrantLock>`) — `beginRebuild()`, `walkFileTree` с `preVisitDirectory`, пропускающим
каталоги не корня с именем не по `-?\d+`; файл данных с датой в промежутке `[walkStart, clock.instant()]` на момент
посещения пропускается (сохранён во время обхода — его учли счётчики); дата позже текущего времени — файл из
«будущего», он считается сегодняшним; остальные — по дню своей даты; затем `finishRebuild`, при исключении — `abortRebuild()`. `forEachId()` — тот же
пропуск каталогов. `TEMPORARY_FILE` — `(-?\d+\..+|(storage|info)\.properties\.[0-9a-z]+)\.tmp`. Javadoc
`setTrackStatistics`: выключено по умолчанию; включать на долгоживущем экземпляре, который закрывается. Javadoc
`rebuild()` в `FileStorage` и `IStorage`: обход идёт при работающем хранилище, ошибка — в пределах изменений во время
обхода.

- [ ] **Step 5: Поправить `FileStorageTest`**

`createStorage` → `FileStorageStatisticsTest.tracked(dir, Clock.systemUTC())`; убрать переопределение
`tracksStatistics()` из задачи 2. В `AbstractStorageTest` — `@AfterEach`, закрывающий `storage`, если он
`AutoCloseable`. `storageInfoSurvivesARestart` и `concurrentSavesKeepStorageInfoExact` — `storage.close()`
перед новым экземпляром. `withoutStatisticsTheCountsChangeOnlyOnRebuild` — убрать `setTrackStatistics(false)`
(теперь по умолчанию). `saveSucceedsWhenTheStatisticsCantBeWritten` — вызвать `flush()` и убедиться, что он не бросает.
Тесты раскладки, где корень создаётся заново, создают хранилище как раньше (`fileStorage(dir)` без учёта).

- [ ] **Step 6: Запустить всё** — `"$MVN" -q test` — Expected: PASS.

- [ ] **Step 7: Коммит** — `FileStorage counts in memory and keeps a history by day`.

---

### Task 5: Автоматические обходы

**Files:**
- Modify: `src/main/java/com/nanolaba/filestorage/plain/FileStorageInfo.java`, `src/main/java/com/nanolaba/filestorage/plain/FileStorage.java`
- Test: `src/test/java/com/nanolaba/filestorage/plain/FileStorageStatisticsTest.java`

**Interfaces:**
- Consumes: Task 4.
- Produces (package-private): `static Duration delayUntil(LocalTime time, ZonedDateTime now)`; `static boolean rebuildNeededAfterInit(StoredStatistics stored, long[] infoProperties, Instant now)` — `true`, если статистики нет, нет `lastRebuild`, он старше 24 часов, `damaged` или числа `info.properties` не равны `infoFiles`/`infoBytes`; `static boolean automaticRebuildAllowed(Instant lastRebuild, Instant now)` — `null` или не меньше 20 часов назад; `FileStorage.setRebuildDelayAfterInit(Duration)` (package-private, по умолчанию 1 минута).

- [ ] **Step 1: Падающие тесты**

```java
@Test void theNextRebuildIsAtTheConfiguredLocalTime() // delayUntil(03:00, 2026-03-28T23:00 Europe/Berlin) == 3 ч; в 03:00 ровно — 24 ч
@Test void theDelayFollowsTheClockChange()             // Review Focus 5: delayUntil(03:00, 2026-03-28T12:00 Europe/Berlin) == 14 ч (час съеден переходом на летнее время)
@Test void aRebuildIsNeededAfterInitWhen...()          // таблица: нет статистики / lastRebuild null / 25 ч назад / damaged / info.properties 5 вместо 3 → true; 2 ч назад и числа совпадают → false
@Test void automaticRebuildsKeepTwentyHoursApart()     // 19 ч → false, 20 ч → true, null → true
@Test void aStorageWithoutAHistoryIsWalkedSoonAfterInit() // файлы с датой D1 записаны мимо хранилища; tracked с rebuildTime 03:00 и задержкой 0: в пределах 5 с getLastRebuild() != null и D1 есть в getDays
@Test void aRecentWalkIsNotRepeated()                   // statistics.properties с lastRebuild час назад и infoFiles/infoBytes как в info.properties; init с задержкой 0; через 1 с lastRebuild тот же
```

- [ ] **Step 2: Запустить** — Expected: FAIL.

- [ ] **Step 3: Реализовать**

В `startTracking` при `rebuildTime != null`: если `rebuildNeededAfterInit(...)` — разовый обход через
`rebuildDelayAfterInit`; ежедневный — разовым заданием через `delayUntil(rebuildTime, now в зоне)`, которое после
выполнения ставит себя снова. Автоматический обход: под `StatisticsFiles.locked` перечитать `lastRebuild`; если
`automaticRebuildAllowed` — записать `lastRebuild = clock.instant()` и отпустить замок, затем `rebuilder.rebuild()`
через `tryLock` замка обходов (занят — пропустить); иначе ничего. Ошибки обхода — в журнал. При расхождении
`zone` с записанной в `statistics.properties` — предупреждение в журнал.

- [ ] **Step 4: Запустить всё** — `"$MVN" -q test` — Expected: PASS.
- [ ] **Step 5: Коммит** — `Tracked storages walk their files daily and after a missed walk`.

---

### Task 6: ReadOnlyFileStorage и размер у GzipProxyStorage

**Files:**
- Create: `src/main/java/com/nanolaba/filestorage/plain/ReadOnlyFileStorage.java`
- Modify: `src/main/java/com/nanolaba/filestorage/plain/FileStorage.java` (`init()` и проверка раскладки при `readOnly()`), `src/main/java/com/nanolaba/filestorage/gzip/GzipProxyStorage.java` (`keepSize`)
- Test: `src/test/java/com/nanolaba/filestorage/plain/ReadOnlyFileStorageTest.java`

**Interfaces:**
- Consumes: Task 4 (`FileStorage.readOnly()`, `FileStorageInfo(Path, Clock, ZoneId)`).
- Produces: `public class ReadOnlyFileStorage extends FileStorage` — `save`, `stage` (оба сначала закрывают вход), `write`, `delete`, `rebuild`, `setTrackStatistics(true)` бросают `UnsupportedOperationException("The storage in <root> is read-only")` (для `setTrackStatistics` — без корня, он ещё может быть не задан); `close()` ничего не делает; `readOnly()` → `true`.

- [ ] **Step 1: Падающие тесты `ReadOnlyFileStorageTest`**

```java
@Test void everyChangeIsRefused()           // save (вход закрыт), stage (вход закрыт), write, delete, rebuild, setTrackStatistics(true) → UnsupportedOperationException; файлы корня не изменились
@Test void aMissingRootIsRefusedAndNotCreated() // init() → StorageException; Files.exists(root) == false
@Test void initLeavesTheTreeUntouched()     // корень записан FileStorage версии 0.3.0-образца (файлы данных, info.properties, без storage.properties): снимок путей, размеров и дат до и после init() одинаков
@Test void aStorageOfAnotherLayoutIsRefused() // storage.properties с gz, ReadOnlyFileStorage с dt → StorageException
@Test void filesAreRead()                    // read, readAsStream, size, isExists, forEachId
@Test void theStatisticsOfAnotherInstanceAreSeen() // tracked FileStorage сохраняет и close(); ReadOnlyFileStorage: getFileCount() и getDays() те же
@Test void gzipOverReadOnlyStoragesReadsAndSizes() // запись через GzipProxyStorage(FileStorage gz, filesizes FileStorage); чтение через GzipProxyStorage(ReadOnly gz, ReadOnly пустой filesizes): readAsStream и size() верны, size() не бросает
```

- [ ] **Step 2: Запустить** — `"$MVN" -q test -Dtest=ReadOnlyFileStorageTest` — Expected: FAIL.

- [ ] **Step 3: Реализовать**

`FileStorage.init()` при `readOnly()`: корня нет — `StorageException` независимо от `createRootDirectory`;
`checkLayout` не вызывает `layout.write(root)`; статистика — только `new FileStorageInfo(root, clock, zone)` без
`startTracking`. `GzipProxyStorage.keepSize`: `UnsupportedOperationException` из `filesizeStorage.save` —
размер не запоминается, без попытки удалить и без исключения.

- [ ] **Step 4: Запустить всё** — `"$MVN" -q test` — Expected: PASS.
- [ ] **Step 5: Коммит** — `ReadOnlyFileStorage opens a storage without changing it`.

---

### Task 7: Конвертер сохраняет даты файлов

**Files:**
- Modify: `src/main/java/com/nanolaba/filestorage/util/PlainToGzipConverter.java` (`convertFile`)
- Test: `src/test/java/com/nanolaba/filestorage/util/PlainToGzipConverterTest.java`

- [ ] **Step 1: Падающий тест** — `convertedFilesKeepTheirModificationTime`: у `.dt` дата `2020-05-01T10:00:00Z`; после
  конвертации `Files.getLastModifiedTime(<.gz>)` равна ей.
- [ ] **Step 2: Запустить** — `"$MVN" -q test -Dtest=PlainToGzipConverterTest` — Expected: FAIL.
- [ ] **Step 3: Реализовать** — `Files.setLastModifiedTime(temp, before.lastModifiedTime())` после записи и `sync`,
  до переноса; Javadoc класса: после конвертации и `rebuild()` лежащие файлы во всех днях — в сжатых байтах, а
  `gone`/`removed` прошлых дней — в несжатых.
- [ ] **Step 4: Запустить** — Expected: PASS.
- [ ] **Step 5: Коммит** — `PlainToGzipConverter keeps the modification time of each file`.

---

### Task 8: Документация и выпуск 0.4.0

**Files:**
- Modify: `CLAUDE.md`, `README.md` (если описывает статистику или `trackStatistics`), `pom.xml` (`<version>0.4.0</version>`), `docs/superpowers/specs/2026-12-02-storage-statistics-design.md` (статус «согласовано», решения плана 1–5)

- [ ] **Step 1: CLAUDE.md** — разделы о `FileStorageInfo` (новая модель, `statistics/`, поток, обходы, значения по
  умолчанию), `trackStatistics` по умолчанию выключен, `ReadOnlyFileStorage`, пропуск нецифровых каталогов,
  потребители (sudexpa.workflow, `filesizes/` внутри корня).
- [ ] **Step 2: Полный прогон** — `"$MVN" -q test` — Expected: PASS, без пропущенных тестов, кроме ОС-зависимых.
- [ ] **Step 3: Локальная установка** — `"$MVN" -q install` — Expected: `~/.m2/repository/com/nanolaba/filestorage/0.4.0/` содержит jar.
- [ ] **Step 4: Коммит выпуска** — тема `0.4.0: storage statistics by day, opt-in, and ReadOnlyFileStorage`.

---

### Task 9: nanolaba-wicket-framework на 0.4.0

**Files:**
- Modify: `P:\github\nanolaba\nanolaba-wicket-framework\pom.xml` — `<nanolaba-filestorage.version>0.4.0</nanolaba-filestorage.version>`

- [ ] **Step 1: Сборка** — `export JAVA_HOME="/c/Program Files/Java/jdk-25.0.5.1"`; из корня фреймворка
  `"$MVN" -q install -DskipTests` — Expected: успех (фреймворк использует только `IStorage`, `StagedSave`,
  `StorageException`).
- [ ] **Step 2: Коммит** — по-русски в стиле репозитория: `filestorage 0.4.0: статистика по дням, по умолчанию выключена; ReadOnlyFileStorage`.

---

### Task 10: sudexpa2

**Files:**
- Modify: `P:\github\andriishin\sudexpa2\war\src\main\java\ru\sudexpa\web\services\impl\ExampleServiceImpl.java:211`, `P:\github\andriishin\sudexpa2\war\src\main\java\ru\sudexpa\web\util\example\CreateDescriptionForExample.java:58` — `new ReadOnlyFileStorage()` вместо `new FileStorage()` (тип переменной и импорт)
- Modify: `P:\github\andriishin\sudexpa2\persistence\src\main\resources\persistence-se-context.xml:186` — в бин хранилища вложений `<property name="trackStatistics" value="#{systemProperties['persistence-config-attachments-statistics']?:'true'}"/>`
- Modify: `P:\github\andriishin\sudexpa2\AGENTS.md` — свойство `persistence-config-attachments-statistics` в таблицу системных свойств рядом с `persistence-config-attachments-folder`

- [ ] **Step 1: Сборка и тест** — JDK 25; `"$MVN" -q test -pl war -am -Dtest=ExampleServiceImplTest -Dsurefire.failIfNoSpecifiedTests=false` — Expected: PASS. Если тесту нужна недоступная база — сообщить и ограничиться `"$MVN" -q compile -pl war -am`.
- [ ] **Step 2: Коммит** — только эти пути; неотслеживаемый `prompt.md` не трогать. Сообщение: `Чтение заключений workflow — через ReadOnlyFileStorage, статистика вложений включена`.

---

### Task 11: sudexpa.workflow

**Files:**
- Modify: `P:\sudexpa.workflow\persistence\src\main\resources\persistence-sw-context.xml:351` — в бин `fileStorage` то же свойство `trackStatistics`, что в задаче 10; `filesizeStorage` не трогать
- Modify: `P:\sudexpa.workflow\scripts\start-local.ps1:156` — в `CATALINA_OPTS` добавить `-Dpersistence-config-attachments-statistics=false`

- [ ] **Step 1: Сборка** — JDK 25; `"$MVN" -q compile -pl war -am` — Expected: успех.
- [ ] **Step 2: Коммит** — только эти пути (в рабочей копии много чужих неотслеживаемых файлов). Сообщение: `Статистика хранилища вложений включена; локальный запуск по резервной копии её не пишет`.
