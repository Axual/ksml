# Benchmarks

The `ksml` module has JMH benchmarks in its test classes. They do not run in the build.

| Benchmark | What it measures |
|-----------|------------------|
| `io.axual.ksml.python.PythonBytesBenchmark` | A `bytes` value into Python and back, for 100 bytes, 1 KB and 1 MB |
| `io.axual.ksml.python.PythonUInt64Benchmark` | A `uint64` value into Python and back, for a value that fits a long and one above 2^63 - 1 |

## How to run

Use a GraalVM JDK, as for the tests. Compile the test classes, write the class path to a file, and start JMH with the name of the benchmark:

```bash
mvn test-compile -pl ksml -am -DskipTests
mvn dependency:build-classpath -pl ksml -Dmdep.includeScope=test -Dmdep.outputFile=/tmp/ksml-cp.txt
cd ksml
java -cp "target/test-classes:target/classes:$(cat /tmp/ksml-cp.txt)" org.openjdk.jmh.Main PythonBytesBenchmark
```

The defaults are 3 forks, 3 warm-up and 5 measured rounds of 2 seconds. For a quick check, add `-f 1 -wi 2 -i 3 -w 1 -r 1`.

## Results

`PythonBytesBenchmark` on a MacBook (GraalVM 25.6, one fork, so only as a rough guide):

| Size | Into Python | Back from Python |
|------|-------------|------------------|
| 100 bytes | 0.2 µs | 0.2 µs |
| 1 KB | 0.3 µs | 0.4 µs |
| 1 MB | 82 µs | 711 µs |

Before KSML 2.0, the value was a Python list of ints, built and read one item at a time: about 4.5 µs into Python and 4.7 µs back for 100 bytes, and about 200 ms into Python for 1 MB.

`PythonUInt64Benchmark` on a MacBook (GraalVM 25.6, one fork, so only as a rough guide):

| Value | Into Python | Back from Python |
|-------|-------------|------------------|
| 42 | 0.01 µs | 0.01 µs |
| 2^64 - 1 | 0.4 µs | 0.3 µs |

A struct of 10 fields takes about 8 µs into Python, so a large `uint64` field adds a few percent.
