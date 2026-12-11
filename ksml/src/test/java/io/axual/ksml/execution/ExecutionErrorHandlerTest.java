package io.axual.ksml.execution;

/*-
 * ========================LICENSE_START=================================
 * KSML
 * %%
 * Copyright (C) 2021 - 2024 Axual B.V.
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

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.streams.errors.ErrorHandlerContext;
import org.apache.kafka.streams.errors.ProductionExceptionHandler;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import static io.axual.ksml.execution.ErrorHandler.HandlerType.CONTINUE_ON_FAIL;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that {@link ExecutionErrorHandler} delegates serialization errors to the shared {@link ErrorHandling}
 * held by {@link ExecutionContext}.
 */
@ExtendWith(MockitoExtension.class)
class ExecutionErrorHandlerTest {

    @Mock
    private ErrorHandlerContext context;

    private final ExecutionErrorHandler handler = new ExecutionErrorHandler();

    @AfterEach
    void restoreHandlers() {
        // ErrorHandling lives on the shared ExecutionContext singleton, so reset it to a neutral default
        applyHandlers(CONTINUE_ON_FAIL);
    }

    private static void applyHandlers(final ErrorHandler.HandlerType type) {
        final var errorHandling = ExecutionContext.INSTANCE.errorHandling();
        errorHandling.setConsumeHandler(new ErrorHandler(false, "test.logger", false, type));
        errorHandling.setProcessHandler(new ErrorHandler(false, "test.logger", false, type));
        errorHandling.setProduceHandler(new ErrorHandler(false, "test.logger", false, type));
    }

    @Test
    @DisplayName("serialization error handling is delegated to the shared error handling")
    void delegatesSerializationErrorHandling() {
        // The Kafka Streams default returns FAIL, so only the delegation can return RESUME
        applyHandlers(CONTINUE_ON_FAIL);
        final var rec = new ProducerRecord<>("topic", "k", "v");
        assertThat(handler.handleSerializationError(context, rec, new RuntimeException("boom"), ProductionExceptionHandler.SerializationExceptionOrigin.VALUE).result())
                .isEqualTo(ProductionExceptionHandler.Result.RESUME);
    }
}
