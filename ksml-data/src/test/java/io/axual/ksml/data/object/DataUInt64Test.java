package io.axual.ksml.data.object;

/*-
 * ========================LICENSE_START=================================
 * KSML Data Library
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

import io.axual.ksml.data.exception.DataException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigInteger;

import static io.axual.ksml.data.object.DataObject.Printer.INTERNAL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DataUInt64Test {
    private static final BigInteger TWO_TO_63 = BigInteger.ONE.shiftLeft(63);

    @ParameterizedTest
    @ValueSource(strings = {"0", "9223372036854775807", "9223372036854775808", "18446744073709551615"})
    void keepsTheValueThroughTheBits(String text) {
        final var value = new BigInteger(text);
        final var result = DataUInt64.of(value);

        assertThat(result.value()).isEqualTo(value.longValue());
        assertThat(new BigInteger(result.unsignedValue().toString())).isEqualTo(value);
        assertThat(result.toString(INTERNAL)).isEqualTo(text);
        assertThat(result.doubleValue()).isEqualTo(value.doubleValue());
        assertThat(result.type()).isEqualTo(DataLong.DATATYPE);
    }

    @Test
    void givesALongUpTo2To63Minus1AndABigIntegerAbove() {
        assertThat(new DataUInt64(Long.MAX_VALUE).unsignedValue()).isEqualTo(Long.MAX_VALUE);
        assertThat(new DataUInt64(Long.MIN_VALUE).unsignedValue()).isEqualTo(TWO_TO_63);
        assertThat(new DataUInt64(null).unsignedValue()).isNull();
    }

    @ParameterizedTest
    @ValueSource(strings = {"-1", "18446744073709551616"})
    void rejectsNumbersOutOfRange(String text) {
        final var value = new BigInteger(text);
        assertThatThrownBy(() -> DataUInt64.of(value))
                .isInstanceOf(DataException.class)
                .hasMessageContaining(text)
                .hasMessageContaining("[0, 18446744073709551615]");
    }

    @Test
    void signedValueFailsAbove2To63Minus1() {
        assertThat(new DataUInt64(5L).signedValue()).isEqualTo(5L);
        final var large = new DataUInt64(-1L);
        assertThatThrownBy(large::signedValue)
                .isInstanceOf(DataException.class)
                .hasMessageContaining("18446744073709551615 does not fit in a long");
    }

    @Test
    void roundsLargeValuesToTheNearestDouble() {
        // 2^64 - 1 has more than 53 bits, so it rounds up to 2^64
        assertThat(new DataUInt64(-1L).doubleValue()).isEqualTo(Math.pow(2, 64));
        assertThat(DataUInt64.of(TWO_TO_63.add(BigInteger.valueOf(1025))).doubleValue())
                .isEqualTo(TWO_TO_63.add(BigInteger.valueOf(1025)).doubleValue());
    }

    @Test
    void isNeverEqualToALongWithTheSameBits() {
        assertThat(new DataUInt64(-1L)).isNotEqualTo(new DataLong(-1L));
        assertThat(new DataLong(-1L)).isNotEqualTo(new DataUInt64(-1L));
        assertThat(new DataUInt64(-1L)).isEqualTo(new DataUInt64(-1L)).hasSameHashCodeAs(new DataUInt64(-1L));
        assertThat(new DataUInt64(-1L)).isNotEqualTo(new DataUInt64(1L));
    }
}
