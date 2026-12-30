package io.axual.ksml.runner;

/*-
 * ========================LICENSE_START=================================
 * KSML Runner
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

import io.axual.ksml.execution.ErrorHandler;
import io.axual.ksml.runner.KSMLRunner.ErrorChannel;
import io.axual.ksml.runner.config.ErrorHandlingConfig;
import io.axual.ksml.runner.config.ErrorHandlingConfig.ErrorTypeHandlingConfig;
import io.axual.ksml.runner.config.ErrorHandlingConfig.ErrorTypeHandlingConfig.Handler;
import io.axual.ksml.runner.config.RunnerConfigMapper;
import io.axual.ksml.runner.exception.ConfigException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class KSMLRunnerErrorHandlerTest {

    @ParameterizedTest(name = "handler {0} -> {1}, retry-capable")
    @CsvSource({
            "STOP,     STOP_ON_FAIL",
            "CONTINUE, CONTINUE_ON_FAIL",
            "RETRY,    RETRY_ON_FAIL"
    })
    void mapsEveryHandlerToItsHandlerTypeWhenRetryIsSupported(Handler handler, ErrorHandler.HandlerType expected) {
        final var cfg = new ErrorTypeHandlingConfig();
        cfg.handler(handler);
        assertThat(KSMLRunner.getErrorHandler(cfg, ErrorChannel.PRODUCE, null).handlerType()).isEqualTo(expected);
    }

    @ParameterizedTest(name = "handler {0} -> {1}, non-retry-capable")
    @CsvSource({
            "STOP,     STOP_ON_FAIL",
            "CONTINUE, CONTINUE_ON_FAIL"
    })
    void mapsNonRetryHandlersEvenWhenRetryIsUnsupported(Handler handler, ErrorHandler.HandlerType expected) {
        final var cfg = new ErrorTypeHandlingConfig();
        cfg.handler(handler);
        assertThat(KSMLRunner.getErrorHandler(cfg, ErrorChannel.CONSUME, null).handlerType()).isEqualTo(expected);
    }

    @Test
    void rejectsRetryOnFailWhenNotSupported() {
        final var cfg = new ErrorTypeHandlingConfig();
        cfg.handler(Handler.RETRY); // e.g. configured for consume or process, which cannot retry
        assertThatThrownBy(() -> KSMLRunner.getErrorHandler(cfg, ErrorChannel.CONSUME, null))
                .isInstanceOf(ConfigException.class)
                .hasMessageContaining("retryOnFail")
                .hasMessageContaining("consume");
    }

    @Test
    void nullHandlerFallsBackToStopWithoutThrowing() {
        final var cfg = new ErrorTypeHandlingConfig();
        cfg.handler(null); // mirrors an empty "handler:" entry in the YAML config
        assertThatCode(() -> KSMLRunner.getErrorHandler(cfg, ErrorChannel.CONSUME, null)).doesNotThrowAnyException();
        assertThat(KSMLRunner.getErrorHandler(cfg, ErrorChannel.CONSUME, null).handlerType())
                .isEqualTo(ErrorHandler.HandlerType.STOP_ON_FAIL);
    }

    @Test
    void deadLetterTopicFallsBackToTheKafkaSetting() {
        final var cfg = new ErrorTypeHandlingConfig();
        assertThat(KSMLRunner.getErrorHandler(cfg, ErrorChannel.CONSUME, "dlq").deadLetterTopic()).isEqualTo("dlq");
        assertThat(KSMLRunner.getErrorHandler(cfg, ErrorChannel.CONSUME, null).deadLetterTopic()).isNull();
    }

    @Test
    void deadLetterTopicOfTheErrorTypeWinsOverTheKafkaSetting() {
        final var cfg = new ErrorTypeHandlingConfig();
        cfg.deadLetterTopic("process_errors");
        assertThat(KSMLRunner.getErrorHandler(cfg, ErrorChannel.PROCESS, "dlq").deadLetterTopic()).isEqualTo("process_errors");
    }

    @Test
    void blankDeadLetterTopicTurnsTheKafkaSettingOff() {
        final var cfg = new ErrorTypeHandlingConfig();
        cfg.deadLetterTopic(" ");
        assertThat(KSMLRunner.getErrorHandler(cfg, ErrorChannel.PRODUCE, "dlq").deadLetterTopic()).isNull();
    }

    @Test
    void emptyDeadLetterTopicInYamlTurnsTheKafkaSettingOff() {
        final var config = RunnerConfigMapper.INSTANCE.readValue("""
                consume:
                  handler: continueOnFail
                  deadLetterTopic: ""
                """, ErrorHandlingConfig.class);
        assertThat(KSMLRunner.getErrorHandler(config.consumerErrorHandlingConfig(), ErrorChannel.CONSUME, "dlq").deadLetterTopic()).isNull();
    }
}
