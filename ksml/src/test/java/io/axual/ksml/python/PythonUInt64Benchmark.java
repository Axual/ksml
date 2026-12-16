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

import io.axual.ksml.data.object.DataUInt64;
import io.axual.ksml.data.type.DataType;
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

import java.util.concurrent.TimeUnit;

/**
 * Measures how fast a {@code uint64} value goes into Python and back. A small value fits a long, a large value is
 * above 2^63 - 1 and needs a Python int that a long can not hold. It does not run in the build. How to run it:
 * {@code developerdocs/benchmarks.md}.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(3)
public class PythonUInt64Benchmark {
    @Param({"small", "large"})
    public String size;

    private Context context;
    private PythonDataObjectMapper mapper;
    private DataUInt64 data;
    private Value pythonInt;

    @Setup(Level.Trial)
    public void setUp() {
        context = Context.newBuilder("python").allowHostAccess(HostAccess.EXPLICIT).build();
        mapper = new PythonDataObjectMapper(context);
        data = new DataUInt64("small".equals(size) ? 42L : -1L);
        pythonInt = mapper.fromDataObject(data);
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        context.close();
    }

    /** A {@code uint64} value from Kafka into Python. */
    @Benchmark
    public Value toPython() {
        return mapper.fromDataObject(data);
    }

    /** A Python int that a function returns in a message field, back to KSML. */
    @Benchmark
    public Object fromPython() {
        return mapper.toDataObject(DataType.UNKNOWN, pythonInt);
    }
}
