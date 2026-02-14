# Test Coverage Analysis

## Current State

The project has **zero test coverage**. There are no test files, no `src/test` directory, and no test dependencies (JUnit, Mockito, etc.) in `pom.xml`. The CI/CD pipeline (`maven-publish.yml`) builds and publishes the artifact without running any tests.

**Source files:** 23 Java files across 5 modules
**Test files:** 0
**Test dependencies:** None

---

## Module Breakdown and Recommended Tests

### 1. Kafka Core (`kafka/` -- 3 abstract classes, 3 implementations)

This is the most critical module. It contains the reactive producer/consumer logic and is the primary value proposition of the library.

#### `AbstractProducer` -- Priority: HIGH

| What to test | Type | Why |
|---|---|---|
| `send(key, value, correlationMetadata)` creates a correct `ProducerRecord` with the configured topic name | Unit | Core send path; verifies record construction |
| `send(key, value)` delegates to the 3-arg overload with `null` metadata | Unit | Ensures the convenience overload works |
| `send()` returns the `SenderResult` from the underlying `KafkaSender` | Unit | Verifies reactive pipeline wiring |
| Error propagation when `KafkaSender.send()` fails | Unit | No error handling exists -- tests document the behavior |

#### `AbstractConsumer` -- Priority: HIGH

| What to test | Type | Why |
|---|---|---|
| `start()` subscribes to the receiver and processes records via `process()` | Unit | Core consumption loop |
| `start()` applies rate limiting when `rateLimit` and `period` are set | Unit | Rate-limiting is a key feature with math (`period.dividedBy(rateLimit)`) that could break |
| `start()` skips rate limiting when `rateLimit` or `period` is null | Unit | Conditional branch needs coverage |
| `stop()` disposes the subscription | Unit | Resource cleanup |
| `stop()` throws `NullPointerException` if called before `start()` | Unit | `disposable` is null before `start()` -- this is a latent bug worth documenting |
| `pause()` pauses all assigned partitions | Unit | Consumer lifecycle control |
| `resume()` resumes all assigned partitions | Unit | Consumer lifecycle control |
| `seekToBeginning()` / `seekToEnd()` seek all assigned partitions | Unit | Seek operations |
| `seekToTimestamp()` resolves offsets for all partitions and seeks to them | Unit | Most complex method -- builds a timestamp map, resolves offsets, and seeks |
| `seekToTimestamp()` with a timestamp that has no matching offset | Unit | `offsetsForTimes` may return null `OffsetAndTimestamp` -- current code will throw `NullPointerException` |

#### `AbstractFilterConsumer` -- Priority: MEDIUM

| What to test | Type | Why |
|---|---|---|
| `start()` calls `stopConsumer()` before filtering | Unit | Order of operations matters |
| `start()` filters records via `filterRecord()` | Unit | Only matching records should reach `process()` |
| `start()` increments `recordProcessed` counter for each processed record | Unit | Counter accuracy |
| `stop()` logs the total processed count and disposes | Unit | Cleanup + observability |

#### `KafkaFilterConsumer` -- Priority: MEDIUM

| What to test | Type | Why |
|---|---|---|
| `filterRecord()` returns true for values containing "V-100" | Unit | Filter logic |
| `filterRecord()` returns false for values not containing "V-100" | Unit | Negative case |
| `stopConsumer()` calls `stop()` when record timestamp is older than 2 days | Unit | Timestamp comparison logic with time zones |
| `stopConsumer()` does not stop when record timestamp is recent | Unit | Negative case |

---

### 2. Redis Module (`redis/` -- 4 files)

#### `RedisService` -- Priority: MEDIUM

| What to test | Type | Why |
|---|---|---|
| `getData(key)` delegates to `redisRepository.findByKey()` | Unit | Wiring verification |
| `storeData(key, data, ttl)` delegates to `redisRepository.save()` | Unit | Wiring verification |
| `getTtl(key)` delegates to `redisRepository.getTtl()` | Unit | Wiring verification |

#### `RedisRepository` -- Priority: MEDIUM

| What to test | Type | Why |
|---|---|---|
| `save(key, data, ttl)` stores data with correct TTL | Integration | Validates actual Redis interaction |
| `findByKey(key)` returns stored data | Integration | Round-trip verification |
| `findByKey(key)` returns empty Mono for missing keys | Integration | Null/empty behavior |
| `getTtl(key)` returns the correct remaining TTL | Integration | TTL accuracy |

---

### 3. Controller (`controller/` -- 1 file)

#### `RedisController` -- Priority: MEDIUM

| What to test | Type | Why |
|---|---|---|
| `GET /redis/{key}` returns 200 with value when key exists | WebFlux test | HTTP contract |
| `GET /redis/{key}` returns 200 with empty body when key is missing | WebFlux test | Behavior for missing keys (currently returns empty Mono, not 404) |
| Response content type is correct | WebFlux test | HTTP contract |

---

### 4. Configuration (`kafka/config/`, `redis/`) -- Priority: LOW-MEDIUM

#### `KafkaReceiverConfig` -- Priority: MEDIUM

| What to test | Type | Why |
|---|---|---|
| Consumer properties are correctly mapped from `KafkaConsumerProperties` | Unit | Misconfigured deserializers or group IDs cause silent failures |
| Receiver subscribes to the correct topic | Unit | Wrong topic = lost messages |
| Assign listener seeks to beginning | Unit | This is an important behavioral choice that should be validated |

#### `KafkaSenderConfig` -- Priority: MEDIUM

| What to test | Type | Why |
|---|---|---|
| Producer properties are correctly mapped (serializers, acks, compression, linger) | Unit | Misconfigured producers cause data loss (`acks` setting) or performance issues |

#### `KafkaAdminConfig` -- Priority: LOW

| What to test | Type | Why |
|---|---|---|
| `createTopic()` builds a topic with correct name, partitions, replication factor, and compression | Unit | Topic misconfiguration is hard to debug in production |

#### `RedisConfig` -- Priority: LOW

| What to test | Type | Why |
|---|---|---|
| `reactiveRedisConnectionFactory()` uses correct hostname and port | Unit | Connection failures at startup |

---

### 5. Startup (`startup/` -- 4 files) -- Priority: LOW

| What to test | Type | Why |
|---|---|---|
| `KafkaProducerStartUp` is only created when `startup.producer.enabled=true` | Integration | `@ConditionalOnProperty` correctness |
| `KafkaConsumerStartUp` is only created when `startup.consumer.enabled=true` | Integration | Same |
| `AbstractStartUpApplication` calls `startUp()` on `ApplicationReadyEvent` | Unit | Event listener wiring |

---

## Latent Bugs Discovered During Analysis

1. **`AbstractConsumer.stop()` -- NullPointerException if called before `start()`**
   `disposable` is `null` until `start()` is called. Calling `stop()` first will throw an NPE. (`AbstractConsumer.java:67`)

2. **`AbstractConsumer.seekToTimestamp()` -- NullPointerException for unknown timestamps**
   `offsetsForTimes()` can return `null` values in the map when no offset exists for the given timestamp. The code unconditionally calls `offsetAndTimestamp.offset()` without a null check. (`AbstractConsumer.java:91`)

3. **`KafkaFilterConsumer.stopConsumer()` -- Incorrect timestamp comparison**
   The method compares `LocalDateTime.now().minusDays(2).toEpochSecond(ZoneOffset.UTC)` (seconds) against `record.timestamp()` (milliseconds). These units don't match, so the stop condition will almost never trigger correctly. (`KafkaFilterConsumer.java:24`)

---

## Recommended Test Infrastructure

### Dependencies to Add to `pom.xml`

```xml
<!-- Test Dependencies -->
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-test</artifactId>
    <scope>test</scope>
</dependency>
<dependency>
    <groupId>io.projectreactor</groupId>
    <artifactId>reactor-test</artifactId>
    <scope>test</scope>
</dependency>
```

`spring-boot-starter-test` brings JUnit 5, Mockito, AssertJ, and Spring Test. `reactor-test` provides `StepVerifier` for testing reactive pipelines.

### Suggested Test Directory Structure

```
src/test/java/org/shekhawat/coder/
├── kafka/
│   ├── AbstractProducerTest.java
│   ├── AbstractConsumerTest.java
│   ├── AbstractFilterConsumerTest.java
│   ├── KafkaFilterConsumerTest.java
│   └── config/
│       ├── KafkaReceiverConfigTest.java
│       └── KafkaSenderConfigTest.java
├── redis/
│   ├── RedisServiceTest.java
│   ├── RedisRepositoryIntegrationTest.java
│   └── RedisConfigTest.java
├── controller/
│   └── RedisControllerTest.java
└── startup/
    └── StartupConditionalTest.java
```

### Implementation Priority Order

1. **`AbstractProducerTest`** -- highest business value, testable with mocked `KafkaSender`
2. **`AbstractConsumerTest`** -- most complex logic, most latent bugs
3. **`KafkaFilterConsumerTest`** -- contains the timestamp unit mismatch bug
4. **`RedisControllerTest`** -- validates the only HTTP contract
5. **`RedisServiceTest`** -- straightforward delegation tests
6. **`KafkaReceiverConfigTest` / `KafkaSenderConfigTest`** -- catch configuration drift
7. **`RedisRepositoryIntegrationTest`** -- requires embedded Redis (Testcontainers recommended)
8. **`StartupConditionalTest`** -- validates conditional bean loading
