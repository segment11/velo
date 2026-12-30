# Velo Agent Guidelines

This file contains guidelines for agentic coding agents working on the Velo codebase.

## Project Overview

Velo is a Redis protocol compatible, http protocol supported, low-latency, hash index based, slot sharding,
multi-threading key-value storage
system written in Java with Groovy components.

## Preparation

- Need installed JDK 21
- Need installed Gradle 8.14+

## Build Commands

### Core Commands

```bash
# Build the project, prefer
# (also copies runtime deps, log4j2.xml, velo.properties and the dyn scripts into build/libs)
./gradlew jar

# Run all tests in all Gradle projects, including submodules
./gradlew test

# Run root Velo tests only (ignores submodule test tasks)
./gradlew :test

# Run a single root Velo test class
./gradlew :test --tests "io.velo.UtilsTest"

# Run a single root Velo test method (Spock/Groovy)
./gradlew :test --tests "io.velo.UtilsTest.test base"

# Run root Velo tests with specific pattern
./gradlew :test --tests "*Test"

# Clean build artifacts
./gradlew clean

# Create fat JAR for deployment, not prefer
./gradlew fatJar

# Run JMH benchmarks
./gradlew jmh

# Run specific JMH benchmark
./gradlew jmh -Pjmh.includes="SlotCalc*"

# Generate test coverage report (also runs automatically after every test task,
# so its Total row reflects only whatever test class ran last — see Testing Guidelines)
./gradlew jacocoTestReport

# Run after build
cd build/libs && java -XX:+UseZGC -XX:+ZGenerational -XX:MaxDirectMemorySize=64m -jar velo-1.2.0.jar

# Run with memory limit
java -Xmx8g -Xms8g -XX:+UseZGC -XX:+ZGenerational -XX:MaxDirectMemorySize=64m -jar velo-1.2.0.jar
```

### Test Execution Notes

- Tests use Spock framework (Groovy-based) with JUnit 5 platform
- Prefer `./gradlew :test --tests "..."` for focused root-module unit tests; plain `./gradlew test` also selects
  `segment_common:test` and `segmentweb:test`
- Max heap size: 8G for tests
- Fork every: 1 test (isolated test execution)
- Standard streams are shown during test execution
- Test coverage is generated automatically after unit tests; JaCoCo HTML files are under `build/reports/jacocoHtml/`
- Use `scripts/jacoco_cover.py` to quickly check line coverage for a class and line range instead of parsing HTML manually:
  ```bash
  python3 scripts/jacoco_cover.py <fully.qualified.ClassName> <startLine> <endLine>
  python3 scripts/jacoco_cover.py io.velo.command.SGroup 1102 1230           # summary only
  python3 scripts/jacoco_cover.py io.velo.command.SGroup 1102 1230 --src      # with source text
  python3 scripts/jacoco_cover.py io.velo.command.SGroup 1102 1230 --dir /path # custom project root
  ```
- Groovy tests must not bypass Java visibility (see Testing Guidelines); verify with the field access check:
  ```bash
  scripts/test_field_access_check.sh                    # must report 0 field issues
  scripts/test_field_access_check.sh --include-methods  # also checks non-accessible method calls
  scripts/test_field_access_check.sh BGroupTest         # filter by file/class/package
  ```

## Code Style Guidelines

### Java Code Style

#### Imports

- Use `java.*` imports first, then `javax.*`, then third-party, then project (`io.velo.*`), then `import static`
- Group imports by type with a single blank line between groups, sorted alphabetically within each group
- Avoid wildcard imports (`import java.util.*;`)
- Do not use fully qualified class names in code when a normal import is appropriate
- Remove unused imports, but keep imports referenced by Javadoc `{@link ...}` (verify with `./gradlew javadoc`)
- Apply the same import ordering and cleanup rules to Groovy sources (`src/main/groovy`, `dyn/src`, and tests)
- Verify or auto-fix imports across the repo with `scripts/tidy_imports.py`:
  ```bash
  python3 scripts/tidy_imports.py --check-style   # dry-run audit (also checks `final static` and orphaned Javadoc)
  python3 scripts/tidy_imports.py --fix           # auto-fix imports in place
  ```

#### Formatting

- Use 4 spaces for indentation (no tabs)
- Line length: 120 characters preferred
- Opening braces on same line for classes/methods, new line for control structures
- Use modern Java features (var, records, streams) where appropriate

#### Naming Conventions

- Classes: `PascalCase` (e.g., `BaseCommand`, `LocalPersist`)
- Methods: `camelCase` (e.g., `parseSlots`, `handleRequest`)
- Constants: `UPPER_SNAKE_CASE` (e.g., `KEY_MAX_LENGTH`, `VALUE_MAX_LENGTH`)
- Variables: `camelCase` (e.g., `slotNumber`, `keyHash`)
- Packages: `lowercase` (e.g., `io.velo.command`)

#### Documentation

- Public classes and methods should have JavaDoc comments
- Use `@param`, `@return`, and `@throws` tags appropriately
- Keep comments concise and focused on the "why" not the "what"

#### Error Handling

- Use custom exceptions that extend `RuntimeException`
- Exception classes should be descriptive (e.g., `SegmentOverflowException`, `TypeMismatchException`)
- Log errors using SLF4J with appropriate levels
- Handle exceptions gracefully and provide meaningful error responses

### Groovy Code Style

#### General

- Use `CompileStatic` transformation (configured in `config.groovy`)
- Follow Java naming conventions for consistency
- Prefer imports over fully qualified class names in code and tests
- Use type annotations where beneficial for performance
- Use Groovy styles for simpler code (refer to `src/test/groovy/GroovyStyleRefer.groovy`)

#### Testing (Spock)

- Test classes extend `Specification`
- Use given-when-then or expect-where blocks
- Test methods: use descriptive strings with spaces (e.g., `def 'test static methods'()`)
- Arrange tests in logical order with clear setup and teardown

## Architecture Guidelines

### Multi-module Structure
- **velo** (root): Main project
- **segment_common**: Shared utilities submodule
- **segmentweb**: Web framework submodule

### Source Layout
- `src/main/java/io/velo/` — Core Java source
- `src/main/groovy/` — Groovy source (cluster watch/failover management)
- `src/test/groovy/` — Tests (Spock framework)
- `dyn/src/` — Hot-reloadable Groovy commands (cluster, config, info, manage, extend)
- `dyn/test/` — Tests for dynamic commands

### Threading Model
- Network worker threads handle connections
- Slot worker threads handle data operations (thread-local data, run-to-completion model)
- `@ThreadNeedLocal` annotation marks thread-local requirements

### Entry Point
`io.velo.MultiWorkerServer` — main class using ActiveJ launcher

### Package Structure

```
io.velo/             # Main package
├── acl/             # Redis Access control models
├── command/         # Redis commands implementations, group by first letter (A-Z groups)
├── decode/          # RESP request / replication request / http request decoding
├── dyn/             # Some commands are implemented in groovy, use CachedGroovyClassLoader to dyn load last updated groovy file, hot-reload
├── extend/          # Extensions, ignored
├—— ingest/          # Ingestion parquet files, reader
├── metric/          # Metrics adapter to prometheus
├── mock/            # Mock persist layers, use in memory HashMap for testing
├── monitor/         # Monitoring some metrics when running, like top big keys, cpu usage 
├── perf/            # Perf test examples
├── persist/         # Persistence layer: WAL → Key Buckets → Chunk Segments
├── rdb/             # Redis RDB file format read / write, for dump / restore
├── repl/            # Replication functionality
├── reply/           # Redis protocol reply abstraction
├── task/            # Interval execute tasks, delay in an event loop
└── type/            # Redis data types: string, hash, list, set, zset, bitmap, hyperloglog, bloomfilter, geo
```

TIPS: Main packet io.velo features are:

- CompressedValue abstraction
- Zstd dictionary training and management
- Configuration management, for global and for each slot (hash index's sharding)
- Annotations for better readability
- Server Launcher
- Request Handler
- Hash calculation

src/main/groovy:

This is a separate module, for Velo cluster management, like migration, failover, etc.

Some manage commands are implemented in groovy in dir /dyn/src/io/velo/command, now it has
'cluster', 'config', 'command', 'info', 'manage' etc.
User can add new commands besides redis existing commands. Take ManageCommand as example.

### Key Patterns

- Commands are organized alphabetically (AGroup, BGroup, etc.)
- Use abstract base classes for common functionality
- Implement interfaces for extensibility
- Use dependency injection with ActiveJ framework
- Thread-local patterns for multi-threading support

### Performance Considerations

- Use `ByteBuffer` for binary data operations
- Implement efficient memory management for large datasets
- Use compression (Zstd) for value storage
- Optimize for Redis protocol compatibility
- Consider slot-based sharding for scalability

## Development Workflow

### Before Making Changes

1. Run existing tests related to the changes codes to ensure baseline functionality
2. Understand the command structure and slot handling
3. Check for similar implementations in existing code
4. Consider performance implications
5. Consider multi-threading considerations
6. Read dir /doc, there are some design documents

### After Making Changes

1. Run relevant tests: `./gradlew test --tests "*YourTest*"`
2. Run full test suite if changes are significant
3. Check the line coverage of the class you changed with `python3 scripts/jacoco_cover.py <FullyQualifiedClassName> <startLine> <endLine>`. Do NOT judge coverage by the aggregate Total row in `build/reports/jacocoHtml/index.html` — that number only reflects whatever test class ran last, so it is not a property of the codebase. If the changed class is below 80% line coverage, show warnings and consider adding more tests
4. After running relevant tests, inspect the JaCoCo HTML report under `build/reports/jacocoHtml/` and confirm the changed code lines or branches were actually executed; a passing test alone is not enough
5. Test Redis protocol compatibility if applicable — for command changes run a live differential
   against a real Redis (see "Live Velo-vs-Redis differential" below)
6. Verify performance with JMH benchmarks if relevant

### Finding test-only and dead code

`scripts/find_test_only_refs.py` audits main sources for classes whose only references are tests —
or nothing at all — before a cleanup deletes them:

```bash
python3 scripts/find_test_only_refs.py                  # audit root project main sources
python3 scripts/find_test_only_refs.py --submodules     # include segment_common / segmentweb
python3 scripts/find_test_only_refs.py --method clusterNodesSlotRangeList   # check one method name
python3 scripts/find_test_only_refs.py --list BoolReply                     # every file mentioning a name
```

`TEST_ONLY` hits are candidates to delete together with their tests, or to move to the test source set.
`ENTRY_POINT` hits (their own `main()`: perf harnesses, `io.velo.tools`, `io.velo.test.tools`) and
`io.velo.mock` are intentional tool/test support in main — do not delete. `ONLY_IN_COMMENTS_OR_STRINGS`
hits need the referrer read first: it is either dead commented-out code (how `ErrorReplyException` was
found) or Groovy hot-reload loading by path string (`RefreshLoader.getScriptText(...)`).

It is a word-level tool over top-level declarations — always verify a hit by reading the code before
deleting (see the script docstring for the full limitations).

### Finding unused fields (class properties)

`scripts/find_unused_fields.py` audits Java main sources for fields that are no longer used in the
production path — never read at all, read only by tests, or written but never read:

```bash
python3 scripts/find_unused_fields.py --include-public        # source word scan (conservative)
python3 scripts/find_unused_fields.py --list VALUE_MAX_LENGTH # every file mentioning a field name
```

`scripts/field_usage_bytecode.py` resolves the exact read/write counts from the *compiled* classes,
which removes the false positives of word matching (a field named `count` or `size` looks used in a
word scan but is provably never read in bytecode):

```bash
./gradlew compileJava compileGroovy compileTestJava compileTestGroovy
python3 scripts/field_usage_bytecode.py --json /tmp/main.json \
    --classes build/classes/java/main --classes build/classes/groovy/main
python3 scripts/field_usage_bytecode.py --json /tmp/test.json \
    --classes build/classes/java/test --classes build/classes/groovy/test
python3 scripts/find_unused_fields.py --bytecode /tmp/main.json --test-bytecode /tmp/test.json --include-public
```

Read the hit before deleting — these are the false positives the tooling cannot see:

- compile time constants are inlined by javac (`static final`, interface constants, and `final`
  instance fields with a constant initializer), so the bytecode pass must skip them and the word
  scan is the only evidence
- an `@Inject` field that nothing reads can be the DI edge that materializes a service —
  `MultiWorkerServer.primaryServer` is what makes ActiveJ's ServiceGraph create/start the
  `PrimaryServer` (the listen socket); removing it silently stops the server from listening
- `@TestOnly` / `@VisibleForTesting` fields that tests read are deliberate test hooks
  (`KeyAnalysisTask.isNotBusyAfterRun`, `KeyBucketsInOneWalGroup.isSplit`,
  `KGroup.MATCH_MAX_COUNT_KEY`) — keep them
- Groovy tests read fields by dynamic property access (`getProperty` invokedynamic), so the test
  bytecode map under-reports test reads — grep the test sources too before deleting

### Live Velo-vs-Redis differential

For bug fixes / new commands whose observable behavior is a Redis reply, a live differential is the
strongest protocol evidence (ranked #2 after a Spock temp spec in the velo-bug-review skill). How to
run one:

```bash
# 1. Build and start Velo (port comes from build/libs/velo.properties, default 7379)
./gradlew jar
cd build/libs && setsid nohup java -XX:+UseZGC -XX:+ZGenerational -XX:MaxDirectMemorySize=64m \
    -jar velo-1.2.0.jar > /tmp/opencode/velo-run/velo.log 2>&1 < /dev/null &
redis-cli -p 7379 ping   # wait for PONG

# 2. Start an oracle Redis (7.2.x; source tree at ~/ws/redis is 7.2.14)
redis-server --port 6379 --daemonize yes --save "" --appendonly no

# 3. Drive BOTH servers with the same redis-cli commands from one script:
#    echo "### $*" + redis-cli -p 7379 ... into velo.out, same into redis.out
# 4. diff the two transcripts (cat -v for binary GET replies); for huge array replies
#    (PFDEBUG GETREG = 16384 lines) collapse the dump to shape stats before diffing
# 5. Stop both: redis-cli -p 7379 shutdown (Velo implements SHUTDOWN) and
#    redis-cli -p 6379 shutdown nosave
```

Rules:

- Every reply should be byte-identical; any divergence must be either fixed or recorded as a
  documented residual in the bug report (e.g. HLL register values differ — different hash function)
- Probabilistic replies (PFCOUNT estimates) compare within the standard error, not exactly
- Ground truth for expected replies: the local Redis source `~/ws/redis/src` (7.2.14) and
  `~/ws/redis/src/commands/*.json` (arity, flags)
- Commit the evidence: script + transcripts + diff into
  `doc/bug_reviews/logs/<YYYYMMDD_HHMMSS>_<module>_differential_redis72_bug_<N>.log` and reference
  it from the bug report (see the existing 36 logs there for examples)

### Testing Guidelines

- Follow TDD for every feature, bug fix, refactor, and behavior change: write the test first, run it and verify it fails for the expected reason, then implement the minimal code to make it pass
- Exception: for simple feature code removals where the behavior is only deleting unused, obsolete, or unwanted code paths, a strict red/green TDD cycle is not required. Remove the related code and rerun the relevant existing tests.
- For stronger regression tests and branch-focused coverage, refer to `doc/write_better_test_cases_for_ai_agents.md`
- For Redis command tests specifically, refer to `doc/how_to_write_high_coverage_test_cases_for_commands.md`; keep all cases for one command in one `def 'test <command>'()` method
- Write comprehensive tests for new functionality
- Use Spock's data-driven testing for multiple scenarios
- Test edge cases and error conditions
- Mock external dependencies appropriately
- Use as much as existing test codes
- Test thread-safety for concurrent operations
- Groovy tests must not bypass Java visibility with Groovy dynamic access: never read/write non-public fields (`req.@data`, `obj.packagePrivateField`) and never call private or cross-package non-accessible methods from tests — it relies on Groovy runtime reflective fallback, breaks silently on rename, and is flagged by `scripts/test_field_access_check.sh` (must report 0 issues). Prefer the real public entry path; if internal state is genuinely needed, add a minimal `@TestOnly` / `@VisibleForTesting` accessor (getter/setter or widened method) to the production class and use that instead
- After running tests for a change, check the JaCoCo HTML report in `build/reports/jacocoHtml/` for the touched classes and make sure the changed code path was executed

## Bug Reviews Workflow

Bug review documents live under `doc/bug_reviews/`. File naming format: `bug_<N>_<module>_review_round_<R>.md` (e.g., `bug_8_replication_module_review_round_3.md`).

Two-agent collaboration workflow:

1. **AI agent 1 (author)** — Creates a new bug review doc in `doc/bug_reviews/` following the file-name format above. Each bug entry should include: severity, cited files with line ranges, a code excerpt, and a description of the root cause and impact.
2. **AI agent 2 (reviewer)** — Reads the doc, verifies each bug against the current code, and updates the same doc with review notes (e.g., confirming, refuting, or refining each finding).
3. **One AI agent (1 or 2)** — Implements fixes for the confirmed bugs one by one. Each bug fix must follow TDD, must be verified with relevant tests plus JaCoCo coverage inspection, and must end with its own commit before moving to the next bug.
4. **Another AI agent** — Reviews the committed fix, then appends a "Review Feedback" section to the same doc covering: summary of the fix, strengths, concerns, and pre-commit/post-commit follow-ups.

Keep the same doc as the single source of truth across all rounds — append new sections rather than creating parallel files.

### Bug Fix Execution Workflow

After bugs are confirmed in the review doc, fix them in this order and do not batch unrelated confirmed bugs into one commit:

1. Pick one confirmed bug.
2. Add or update the relevant test first.
3. Run the relevant test and confirm it fails for the expected reason.
4. Implement the minimal production code change for that single bug.
5. Re-run the relevant tests and confirm they pass.
6. Inspect the JaCoCo HTML report and confirm the changed lines or branches for that bug were actually executed.
7. Commit that single bug fix with a short commit message.
8. Move to the next confirmed bug and repeat from step 1.

Notes:
- Do not start production code for a bug fix before the failing test exists.
- Exception: for simple code removals where the fix is only deleting unused, obsolete, or unwanted code paths, a new failing test is not required before editing. Remove the related code and rerun the relevant existing tests.
- Do not claim a bug is fixed from a green test alone; JaCoCo confirmation is also required.
- If multiple bugs touch the same area, still keep review, test intent, and commits separated bug by bug unless the user explicitly asks for batching.

> **Tips for bug reviews**: When reviewing bugs in a module, create a new branch based on `main` and name it `review/<module-type>` (e.g., `review/persist`, `review/replication`). The module name can be inferred from existing docs under `doc/design/*.md` (e.g., `doc/design/02_persist_layer_design.md` indicates the `persist` module).

## Configuration

### Key Configuration Files

- `velo.properties`: Main application configuration (slot count, workers, listen address, LRU size, etc.)
- `log4j2.xml`: Logging configuration
- `acl.conf`: ACL rules
- `build.gradle`: Build configuration and dependencies

### Environment Setup

- JDK 21 required
- Gradle 8.14+ (wrapper provided)
- Redis client tools for testing protocol compatibility

## Common Patterns

### Command Implementation

```java
public class YourCommand extends BaseCommand {
    @Override
    public ArrayList<SlotWithKeyHash> parseSlots(String cmd, byte[][] data, int slotNumber) {
        // Parse slot information
    }

    @Override
    public Reply handle() {
        // Implement command logic
    }
}
```

### Error Handling

```java
try{
        // Operation
        }catch(SpecificException e){
        log.

error("Operation failed",e);
    return Reply.

error("ERR operation failed");
}
```

### Testing Pattern

```groovy
def 'test your functionality'() {
    given:
    def setup = createTestSetup()

    when:
    def result = setup.executeOperation()

    then:
    result == expectedValue
}
```

## Performance Optimization

### Memory Management

- Use `BigStringNoMemoryCopy` for large string operations
- Implement efficient byte buffer handling
- Consider off-heap storage for large datasets

### Concurrency

- Use `@ThreadNeedLocal` annotation for thread-local requirements
- Implement proper synchronization for shared resources
- Consider lock-free patterns for high-throughput operations

### Compression

- Use Zstd compression with trained dictionaries
- Implement adaptive compression strategies
- Balance compression ratio vs. performance

## Redis Protocol Compatibility

- Maintain strict Redis protocol compatibility
- Handle RESP (Redis Serialization Protocol) correctly
- Support standard Redis command patterns
- Implement proper error responses in Redis format

## Monitoring and Metrics

- Use Prometheus metrics for monitoring
- Implement custom gauges and counters
- Log performance metrics appropriately
- Monitor memory usage and GC behavior

## Security Considerations

- Implement proper access control with ACL
- Validate input data to prevent injection
- Use secure defaults for configuration
- Consider rate limiting for operations

## Tools and Frameworks

### Core Dependencies

- ActiveJ 6.0-beta2: Async framework
- Zstd-jni: Compression with trainable dictionaries
- Groovy 4.0.12: Dynamic language support
- Spock 2.3: Testing framework
- Jedis 4.4.7: Redis client
- RocksDB 9.7.3: Key analysis only, not main storage
- Apache Curator: ZooKeeper for cluster coordination
- Prometheus simpleclient: Metrics

### Build Tools

- Gradle 8.14: Build system
- JMH 1.36: Performance benchmarking
- JaCoCo 0.8.12: Code coverage

## Notes for Agents

1. **Always run tests** before and after changes, do not run all tests, run only relevant tests
2. **Always check JaCoCo after relevant tests** and confirm the changed lines or branches were executed
3. **Follow existing patterns** rather than introducing new ones
4. **Consider performance implications** of all changes
5. **Maintain Redis compatibility** in all protocol implementations
6. **Test multi-threading scenarios** for concurrent operations
7. **Use proper logging** for debugging and monitoring
8. **Document complex logic** with clear comments
9. **Handle errors gracefully** and provide meaningful messages
10. **Keep commit messages short and simple**, follow history style (e.g., "fix: use slot parse short when repl.")
