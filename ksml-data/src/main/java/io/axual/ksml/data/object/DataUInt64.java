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
import lombok.EqualsAndHashCode;

import java.math.BigInteger;

/**
 * An unsigned 64-bit number, such as a Protobuf {@code uint64} or {@code fixed64} value (logical type
 * {@code UINT64}). It keeps the value as a {@code long} with the same bits, so code that handles a
 * {@link DataLong} passes it on unchanged, but it means 0 to 2^64 - 1: the bits of -1 are 2^64 - 1.
 */
@EqualsAndHashCode
public class DataUInt64 extends DataLong {
    /** The largest value, 2^64 - 1. */
    public static final BigInteger MAX_VALUE = BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE);

    /**
     * @param bits the value as a {@code long} with the same bits, or null
     */
    public DataUInt64(Long bits) {
        super(bits);
    }

    /**
     * @param value a number from 0 to 2^64 - 1
     * @return the value with the same bits
     * @throws DataException when the number is out of range
     */
    public static DataUInt64 of(BigInteger value) {
        if (value.signum() < 0 || value.compareTo(MAX_VALUE) > 0)
            throw new DataException("Value " + value + " does not fit in an unsigned 64-bit number [0, " + MAX_VALUE + "]");
        return new DataUInt64(value.longValue());
    }

    /**
     * @return the value as a Long when it is at most 2^63 - 1, otherwise as a BigInteger; null for a null value
     */
    public Number unsignedValue() {
        final var bits = value();
        if (bits == null || bits >= 0) return bits;
        return new BigInteger(Long.toUnsignedString(bits));
    }

    /**
     * @return the value as a signed long
     * @throws DataException when the value is above 2^63 - 1
     */
    public long signedValue() {
        final long bits = value();
        if (bits < 0)
            throw new DataException("Value " + Long.toUnsignedString(bits) + " does not fit in a long [" + Long.MIN_VALUE + ", " + Long.MAX_VALUE + "]");
        return bits;
    }

    /**
     * @return the value as a double, rounded when it has more than 53 bits
     */
    public double doubleValue() {
        final long bits = value();
        // Halve, keeping the lowest bit for the rounding, and double again
        return bits >= 0 ? bits : ((bits >>> 1) | (bits & 1)) * 2.0;
    }

    @Override
    public String toString(Printer printer) {
        return value() != null && value() < 0 ? Long.toUnsignedString(value()) : super.toString(printer);
    }
}
