package io.axual.ksml.runner.backend;

/*-
 * ========================LICENSE_START=================================
 * KSML Runner
 * %%
 * Copyright (C) 2021 - 2026 Axual B.V.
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

import io.axual.ksml.client.producer.ResolvingProducer;
import io.axual.ksml.data.exception.BaseException;
import io.axual.ksml.generator.TopologyDefinition;
import io.axual.ksml.python.PythonContext;
import io.axual.ksml.python.PythonContextConfig;
import io.axual.ksml.python.PythonFunction;
import io.axual.ksml.runner.exception.RunnerException;
import io.axual.ksml.runner.producer.ExecutableProducer;
import io.axual.ksml.runner.producer.IntervalSchedule;
import lombok.Builder;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

import static java.util.Optional.ofNullable;
import static org.apache.kafka.clients.producer.ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG;
import static org.apache.kafka.clients.producer.ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG;

@Slf4j
public class KafkaProducerRunner implements Runner, AutoCloseable {
    private static final String UNDEFINED = "undefined";
    // Package-private so tests can schedule producers directly when exercising the produce loop.
    final IntervalSchedule scheduler = new IntervalSchedule();
    private final AtomicBoolean stopRunning = new AtomicBoolean(false);
    private final Config config;
    private final Function<Map<String, Object>, Producer<byte[], byte[]>> producerFactory;
    private State currentState;
    private final List<PythonContext> contexts = new ArrayList<>();

    @Builder
    public record Config(
            Map<String, TopologyDefinition> definitions,
            Map<String, String> kafkaConfig,
            PythonContextConfig pythonContextConfig) {
    }

    public KafkaProducerRunner(Config config) {
        this.config = config;
        currentState = State.CREATED;
        this.producerFactory = ResolvingProducer::new;
    }

    // Package private to allow tests to inject configs
    KafkaProducerRunner(Config config, Function<Map<String, Object>, Producer<byte[], byte[]>> producerFactory) {
        this.config = config;
        currentState = State.CREATED;
        this.producerFactory = producerFactory;
    }

    private synchronized void setState(State newState) {
        if (currentState.isValidNextState(newState)) {
            currentState = newState;
        } else {
            log.warn("Illegal Producer State transition. Current state is {}. Invalid next state {}", currentState, newState);
        }
    }

    public void run() {
        log.info("Registering Kafka producer(s)");
        setState(State.STARTING);

        registerProducers();

        try (final Producer<byte[], byte[]> producer = producerFactory.apply(getProducerConfigs())) {
            setState(State.STARTED);
            log.info("Starting Kafka producer(s)");
            runScheduledProducers(producer);
        } catch (Exception e) {
            setState(State.FAILED);
            throw new RunnerException("Unhandled producer exception", e);
        }
        setState(State.STOPPED);
        log.info("Producer(s) stopped");
    }

    /**
     * Sets up the Python context for every definition, pre-registers its functions and schedules its
     * producers. Extracted from {@link #run()} to separate the (Python-bound) registration phase from
     * the produce loop.
     */
    private void registerProducers() {
        try {
            config.definitions.forEach((_, definition) -> {
                // Log the start of the producer
                log.info("Starting producer definition: name={}, version={}, namespace={}",
                        ofNullable(definition.name()).orElse(UNDEFINED),
                        ofNullable(definition.version()).orElse(UNDEFINED),
                        ofNullable(definition.namespace()).orElse(UNDEFINED));
                // Set up the Python context for this definition
                final var context = new PythonContext(config.pythonContextConfig());
                // Register the context so we can clean up afterwards
                this.contexts.add(context);
                // Pre-register all functions in the Python context
                definition.functions().forEach((name, function) -> PythonFunction.forFunction(context, function.withName(name)));
                // Schedule all defined producers
                definition.producers().forEach((name, producer) -> {
                    var ep = ExecutableProducer.forProducer(context, name, producer, config.kafkaConfig);
                    scheduler.schedule(ep);
                    log.info("Scheduled producer: {} {}", name, ofNullable(producer.interval()).map(ms -> ms.toMillis() + "ms").orElse("once"));
                });
            });
        } catch (Exception e) {
            setState(State.FAILED);
            throw new RunnerException("Error while registering functions and producers: " + BaseException.reasonOf(e), e);
        }
    }

    /**
     * Drives the scheduled producers: repeatedly takes the next due producer, produces its messages and
     * reschedules it at {@code startTime + interval} when it asks to be rescheduled, until the runner is
     * stopped, has failed, or nothing is scheduled anymore. Extracted from {@link #run()} so the
     * scheduling/reschedule logic can be unit-tested with a stubbed producer.
     *
     * @param producer the Kafka producer the messages are sent with
     */
    void runScheduledProducers(Producer<byte[], byte[]> producer) {
        while (!stopRunning.get() && scheduler.hasScheduledItems()) {
            var scheduledGenerator = scheduler.getScheduledItem();
            if (scheduledGenerator != null) {
                scheduledGenerator.producer().produceMessages(producer);
                if (scheduledGenerator.producer().shouldReschedule()) {
                    final var interval = scheduledGenerator.producer().interval() != null
                            ? scheduledGenerator.producer().interval().toMillis()
                            : 0L;
                    final long nextTime = scheduledGenerator.startTime() + interval;
                    scheduler.schedule(scheduledGenerator.producer(), nextTime);
                }
            }
        }
    }

    private Map<String, Object> getProducerConfigs() {
        final var result = new HashMap<String, Object>(config.kafkaConfig);
        result.put(KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        result.put(VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        return result;
    }

    @Override
    public synchronized State getState() {
        return currentState;
    }

    @Override
    public void stop() {
        setState(State.STOPPING);
        stopRunning.set(true);
    }

    @Override
    public void close() {
        contexts.forEach(PythonContext::close);
    }
}
