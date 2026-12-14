package io.axual.ksml.python;

/*-
 * ========================LICENSE_START=================================
 * KSML
 * %%
 * Copyright (C) 2021 - 2025 Axual B.V.
 * %%
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 * =========================LICENSE_END==================================
 */

import io.axual.ksml.data.object.DataBytes;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Measures how fast a {@code bytes} value goes into Python and back, for 100 bytes, 1 KB and 1 MB. It does not run in
 * the build. How to run it: {@code developerdocs/benchmarks.md}.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(3)
public class PythonBytesBenchmark {
    @Param({"100", "1024", "1048576"})
    public int size;

    private Context context;
    private PythonDataObjectMapper mapper;
    private DataBytes data;
    private Value pythonBytes;

    @Setup(Level.Trial)
    public void setUp() {
        context = Context.newBuilder("python").allowHostAccess(HostAccess.EXPLICIT).build();
        mapper = new PythonDataObjectMapper(context);
        final var bytes = new byte[size];
        new Random(42).nextBytes(bytes);
        data = new DataBytes(bytes);
        pythonBytes = mapper.fromDataObject(data);
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        context.close();
    }

    /** A {@code bytes} value from Kafka into Python. */
    @Benchmark
    public Value toPython() {
        return mapper.fromDataObject(data);
    }

    /** A Python {@code bytes} value that a function returns, back to KSML. */
    @Benchmark
    public Object fromPython() {
        return mapper.toDataObject(DataBytes.DATATYPE, pythonBytes);
    }
}
