# kafkagen

A cross-platform Java CLI clone of [`michelin/kafkagen`](https://github.com/michelin/kafkagen) for generating, producing, asserting, and exporting Apache Kafka test data on **macOS, Linux, and Windows**.

Supports **Confluent Avro**, **Confluent JSON Schema**, and **plain JSON / String** payloads (with automatic fallback when a Schema Registry URL is omitted or a subject is not found, plus an explicit `--plain` override).

---

## Requirements

- **Java 17+** (tested with OpenJDK 17–27)
- **Maven 3.8+** (to build from source)

---

## Build & Run

Build the shaded fat JAR from the repository root:

```sh
mvn clean package
```

This creates `target/kafkagen-1.0.0.jar` containing all dependencies.

### macOS / Linux

```sh
./bin/kafkagen --help
./bin/kafkagen --version
```

`bin/kafkagen` automatically resolves symlinks, locates `kafkagen-1.0.0.jar` in `../target/`, `../lib/`, or alongside the script, and locates Java via:

1. `$JAVA_HOME/bin/java`
2. `java` on `PATH`
3. `/opt/homebrew/opt/openjdk/bin/java` (Apple Silicon macOS fallback when `/usr/bin/java` is a stub)
4. `/usr/local/opt/openjdk/bin/java` (Intel macOS fallback)

### Windows (Command Prompt / PowerShell)

```bat
bin\kafkagen.cmd --help
bin\kafkagen.cmd --version
```

`bin\kafkagen.cmd` locates `kafkagen-1.0.0.jar` in `..\target\`, `..\lib\`, or alongside the script, and uses `%JAVA_HOME%\bin\java.exe` or `java` on `PATH`.

### Direct JAR Execution

```sh
java -jar target/kafkagen-1.0.0.jar --help
```

### Launcher Environment Variables

| Variable | Description |
| --- | --- |
| `KAFKAGEN_JAR` | Explicit path to `kafkagen-1.0.0.jar` (overrides default search paths). |
| `KAFKAGEN_JAVA_OPTS` | Extra JVM flags passed before `-jar` (e.g. `-Xmx512m`). |
| `JAVA_HOME` | Java 17+ installation directory. |

### Distributing a Packaged Bundle

Copy these three files to any macOS, Linux, or Windows machine with Java 17+:

```text
kafkagen/
├── bin/
│   ├── kafkagen
│   └── kafkagen.cmd
└── lib/
    └── kafkagen-1.0.0.jar
```

---

## Quickstart

1. Copy [`examples/config.yml`](examples/config.yml) to your user configuration directory:
   - macOS / Linux: `~/.kafkagen/config.yml`
   - Windows: `%USERPROFILE%\.kafkagen\config.yml`
2. Verify your active context:
   ```sh
   ./bin/kafkagen config get-contexts
   ./bin/kafkagen config current-context
   ```
3. Produce sample records (plain JSON without Schema Registry):
   ```sh
   ./bin/kafkagen produce --plain -f examples/datasets/users.json users
   ```
4. Assert records on the topic:
   ```sh
   ./bin/kafkagen assert --plain -f examples/datasets/users.json users
   ```
5. Run a scenario file or directory:
   ```sh
   ./bin/kafkagen play --plain -f examples/scenarios/01-dataset.yaml
   ```

---

## CLI Command Reference

### Global Options

```text
kafkagen [-hvV] [COMMAND]
```

| Option | Description |
| --- | --- |
| `-h`, `--help` | Show help message and exit. |
| `-v`, `--verbose` | Enable verbose diagnostic output and stack traces on errors. |
| `-V`, `--version` | Print version information (`1.0.0`) and exit. |

### Exit Codes

| Code | Meaning |
| --- | --- |
| `0` | Success (or `assert` passed). |
| `1` | Runtime error, config/schema error, or `assert` failure/timeout. |
| `2` | CLI usage error (invalid flags, missing required arguments, invalid format/options). |

### `config`

Manage named Kafka / Schema Registry contexts.

```text
kafkagen config [-hV] <action> [<context>]
```

| Action | Description |
| --- | --- |
| `get-contexts` | List configured contexts (active context marked with `*`). |
| `current-context` | Print the active context name. |
| `use-context <context>` | Switch and persist `current-context` in the config file. |

### `sample`

Generate a starter JSON or YAML dataset from a topic's registered key/value schemas (or a plain JSON starter if `--plain` is set or no schema exists).

```text
kafkagen sample [-dhpvV] [--plain] [-f=<format>] [-s=<file>] <topic>
```

| Option | Description |
| --- | --- |
| `-d`, `--doc` | Emit schema field `doc` / `description` comments above fields (JSON output). |
| `-f`, `--format=<format>` | Output format: `json` (default) or `yaml` (`yml`). |
| `-p`, `--pretty` | Wrap non-null union values with their Avro type name (e.g. `{"string": "abc"}`). |
| `-s`, `--save=<file>` | Write output to a file instead of stdout. |
| `--plain` | Skip Schema Registry lookup and emit a plain JSON sample. |

### `produce`

Produce records from a JSON or YAML dataset file to Kafka.

```text
kafkagen produce [-hvV] [--plain] [-f=<file>] [--key-version=<v>] [--value-version=<v>] [<topic>]
```

| Option | Description |
| --- | --- |
| `-f`, `--file=<file>` | Path to a JSON or YAML dataset file. |
| `--key-version=<v>` | Schema Registry subject version for keys (defaults to latest). |
| `--value-version=<v>` | Schema Registry subject version for values (defaults to latest). |
| `--plain` | Force plain JSON / UTF-8 String serialization without Schema Registry lookup. |
| `<topic>` | Default topic (optional if every record in the dataset defines `topic`). |

### `play`

Execute a scenario YAML file (single or multi-document `---`) or a directory of YAML scenario files sorted lexicographically.

```text
kafkagen play [-hvV] [--plain] [-f=<file>]
```

| Option | Description |
| --- | --- |
| `-f`, `--file=<file>` | Scenario YAML file or directory containing `.yaml` / `.yml` files. |
| `--plain` | Force plain JSON / UTF-8 String serialization for produced records. |

### `assert`

Consume from target topic(s) and assert that all expected dataset records appear before the timeout expires.

```text
kafkagen assert [-hsvV] [--plain] [-t[=<startTimestamp>]] [--timeout=<ms>] [-f=<file>] [<topic>]
```

| Option | Description |
| --- | --- |
| `-f`, `--file=<file>` | Expected dataset file (JSON or YAML). |
| `-s`, `--strict` | Strict equality (reject unexpected extra fields). Default `false` (lazy recursive subset match). |
| `-t`, `--timestamp[=<ms>]` | Only inspect records with `timestamp >= <ms>` (epoch milliseconds). |
| `--timeout=<ms>` | Poll timeout in milliseconds (default: `10000`). |
| `--plain` | Force plain JSON / UTF-8 String deserialization without Schema Registry lookup. |
| `<topic>` | Default topic (optional if every expected record defines `topic`). |

Comparisons check `key`, `value` (including explicit `null` tombstones), and any `headers` present in the expected record. On failure or timeout, `kafkagen` prints the unmatched record diffs and exits with code `1`.

### `dataset`

Export records from a Kafka topic to a JSON or YAML dataset.

```text
kafkagen dataset [-chpvV] [--plain] [-f=<format>] [-k=<key>] [-s=<file>] [-o=<spec>...] <topic>
```

| Option | Description |
| --- | --- |
| `-c`, `--compact` | Keep only the latest record per key and drop tombstones (`value == null`). |
| `-f`, `--format=<format>` | Output format: `json` (default) or `yaml` (`yml`). |
| `-k`, `--key=<key>` | Export only records matching the given key (text or JSON string). |
| `-o`, `--offset=<spec>...` | Partition/offset selector (repeatable; exports all offsets if omitted). |
| `-p`, `--pretty` | Pretty-print output and wrap union values with Avro type names. |
| `-s`, `--save=<file>` | Write output to a file instead of stdout. |
| `--plain` | Force plain JSON / UTF-8 String deserialization. |

Supported `-o` / `--offset` formats:

- `0` — all offsets on partition `0`
- `0=5` — single offset `5` on partition `0`
- `0=0-10` — inclusive range `0..10` on partition `0`
- `0=1,3,5` — explicit list of offsets on partition `0`

---

## Configuration Reference

### File Location & Environment Overrides

Default config path:

- **macOS / Linux:** `~/.kafkagen/config.yml` (fallback: `config.yaml`)
- **Windows:** `%USERPROFILE%\.kafkagen\config.yml` (fallback: `config.yaml`)

Environment variables:

- `KAFKAGEN_CONFIG` — raw YAML config content (takes precedence over disk files). Matches upstream Docker usage (`KAFKAGEN_CONFIG="$(<~/.kafkagen/config.yml)"`). Note that `config use-context` fails when config comes from `KAFKAGEN_CONFIG` because it is read-only.
- `KAFKAGEN_HOME` — *(extension)* alternative base directory containing `.kafkagen/config.yml`.

### YAML Schema

`contexts` is a YAML **list** of `{ name, context }` entries:

```yaml
kafkagen:
  truststore-location: /path/to/truststore.p12  # optional global truststore
  insecure-ssl: false                            # optional global flag
  current-context: dev-sasl
  contexts:
    - name: dev-sasl
      context:
        bootstrap-servers: broker1.example.com:9093,broker2.example.com:9093  # required
        security-protocol: SASL_SSL                                           # optional
        sasl-mechanism: SCRAM-SHA-512                                         # required when SASL is used
        sasl-jaas-config: >                                                   # optional
          org.apache.kafka.common.security.scram.ScramLoginModule required
          username="YOUR_USERNAME"
          password="YOUR_PASSWORD";
        kafka-properties:                                                     # optional overrides
          acks: all
        registry-url: https://schema-registry.example.com                     # optional
        registry-properties:                                                  # optional
          basic.auth.credentials.source: USER_INFO
          basic.auth.user.info: "YOUR_API_KEY:YOUR_API_SECRET"
        group-id-prefix: kafkagen-dev                                         # optional
```

See [`examples/config.yml`](examples/config.yml) for a ready-to-edit starter file.

### SSL/TLS, SASL & Schema Registry Auth

- **Truststore:** Setting `truststore-location` propagates `ssl.truststore.location` into both Kafka client and Schema Registry properties unless already overridden per context. Supply `ssl.truststore.password` inside `kafka-properties` / `registry-properties` if required.
- **`insecure-ssl: true`:** Configures a trust-all `SSLSocketFactory` / hostname verifier for Schema Registry HTTPS requests, and sets `ssl.endpoint.identification.algorithm=""` on Kafka clients (disabling broker hostname verification). Note that Kafka's standard Java client does not expose a built-in trust-all `TrustManager`; for self-signed broker CAs, configure `truststore-location` or a custom `ssl.engine.factory.class` in `kafka-properties`.
- **SASL:** When `security-protocol` includes `SASL`, `sasl-mechanism` is required.
- **Schema Registry Auth:** Pass Confluent properties in `registry-properties` (e.g. `basic.auth.credentials.source: USER_INFO` + `basic.auth.user.info`, or `bearer.auth.*`).
- **Format detection:** Default subject strategy is `TopicNameStrategy` (`<topic>-key`, `<topic>-value`), honoring `key.subject.name.strategy` / `value.subject.name.strategy` overrides. If `registry-url` is absent, `--plain` is passed, or a subject returns HTTP 404, `kafkagen` falls back to plain JSON / UTF-8 String.

---

## Scenarios, Datasets, Templates & Random Avro

Ready-to-use examples live in [`examples/`](examples/):

- [`examples/config.yml`](examples/config.yml) — local context + commented `SASL_SSL` example
- [`examples/avro/user.avsc`](examples/avro/user.avsc) — Avro schema with docs, unions, enums, arrays, logical types, and `arg.properties`
- [`examples/datasets/users.json`](examples/datasets/users.json) — JSON dataset with headers, timestamps, nullable fields, and a tombstone
- [`examples/datasets/users.yaml`](examples/datasets/users.yaml) — YAML equivalent dataset
- [`examples/templates/user-template.json`](examples/templates/user-template.json) — JSON template using `${var}` placeholders
- [`examples/scenarios/01-dataset.yaml`](examples/scenarios/01-dataset.yaml) — dataset playback scenario
- [`examples/scenarios/02-template.yaml`](examples/scenarios/02-template.yaml) — template rendering scenario
- [`examples/scenarios/03-avro-random.yaml`](examples/scenarios/03-avro-random.yaml) — random Avro generation scenario

### Dataset Format

A dataset is a JSON or YAML array of record objects:

| Field | Required | Description |
| --- | --- | --- |
| `topic` | No | Overrides or supplies the CLI `<topic>` argument. |
| `key` | No | `null`, primitive/string, or JSON object. |
| `value` | No | `null` (tombstone), primitive/string, or JSON object. |
| `headers` | No | Map of `string -> string` Kafka record headers. |
| `timestamp` | No | Record timestamp in epoch milliseconds. |
| `partition` | No | Explicit target partition index. |
| `keySubjectVersion` | No | Per-record Schema Registry key schema version. |
| `valueSubjectVersion` | No | Per-record Schema Registry value schema version. |

### Scenario YAML Format

Scenarios use Kubernetes-style YAML and support **multi-document files** (`---`) as well as **directory scanning** (executed in lexicographic path order). Relative paths inside `spec` resolve against the scenario file's parent directory.

Exactly one of `datasetFile`, `templateFile`, or `avroFile` must be set per scenario:

```yaml
apiVersion: v1
metadata:
  description: Multi-document scenario example
spec:
  topic: users
  maxInterval: 250           # max random delay in ms between records
  datasetFile: ../datasets/users.yaml
---
apiVersion: v1
metadata:
  description: Generate random Avro messages
spec:
  topic: users-avro
  maxInterval: 100
  avroFile: ../avro/user.avsc
  iterations: 10
```

### Templates (`${var}`)

Templates are valid JSON or YAML files containing `${variableName}` placeholders rendered once per entry in `spec.variables`:

- When a string field equals `"${var}"` exactly, it is replaced with the **typed value** (number, boolean, `null`, array, or object).
- When embedded inside a larger string (e.g. `"${username}@example.com"`), it is interpolated as text.
- Missing variables produce a clear error naming the variable and scenario entry key.

See [`examples/templates/user-template.json`](examples/templates/user-template.json) and [`examples/scenarios/02-template.yaml`](examples/scenarios/02-template.yaml).

### Avro Random Generation (`arg.properties`)

`kafkagen` includes a built-in self-contained Avro random generator supporting all Avro types (including recursive schemas with a cycle-depth guard), logical types (`uuid`, `date`, `timestamp-millis`, `timestamp-micros`, `decimal`), and `arg.properties` annotations:

| Annotation Key | Effect |
| --- | --- |
| `options` | Pick randomly from an explicit list of values (also accepts `avro-random-generator.options`). |
| `range` | Numeric bounds via `{ "min": ..., "max": ... }`. |
| `length` | String/bytes length via `{ "min": ..., "max": ... }` or an exact integer. |
| `regex` | Generate strings matching common regex patterns (e.g. `[a-z][a-z0-9_]{5,12}`, `[A-Z]{3}`, `\d+`). |
| `iteration` | Element count for generated arrays and maps. |

See [`examples/avro/user.avsc`](examples/avro/user.avsc) for annotated fields.

---

## Differences vs Upstream `michelin/kafkagen`

- **Out of scope:** Protobuf schemas are not currently supported (supported formats are Confluent Avro, Confluent JSON Schema, and plain JSON / String).
- **Self-contained random Avro generator:** Implemented directly inside `kafkagen` without requiring an external `avro-random-generator` Maven artifact.
- **Additional flags & helpers:**
  - `--plain` on `sample`, `produce`, `play`, `assert`, and `dataset` to bypass Schema Registry.
  - `--timeout=<ms>` on `assert` (defaults to `10000` ms).
  - `KAFKAGEN_HOME` config base-directory override.
  - Automatic Homebrew OpenJDK fallback in `bin/kafkagen` on macOS.

---

## Running Tests

```sh
mvn test
```
