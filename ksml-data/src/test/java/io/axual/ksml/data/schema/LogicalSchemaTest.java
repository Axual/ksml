package io.axual.ksml.data.schema;

/*-
 * ========================LICENSE_START=================================
 * KSML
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

import io.axual.ksml.data.compare.EqualityFlags;
import io.axual.ksml.data.mapper.DataTypeDataSchemaMapper;
import io.axual.ksml.data.object.DataInteger;
import io.axual.ksml.data.object.DataLong;
import io.axual.ksml.data.object.DataString;
import io.axual.ksml.data.schema.logical.DecimalLogicalType;
import io.axual.ksml.data.schema.logical.LogicalTypeConstants;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class LogicalSchemaTest {
    private final DataTypeDataSchemaMapper typeMapper = new DataTypeDataSchemaMapper();

    @Test
    @DisplayName("LogicalSchema reports the base primitive's type and exposes its base schema")
    void reportsBaseType() {
        final var decimal = new LogicalSchema(new DecimalLogicalType(10, 2));
        assertThat(decimal.type()).isEqualTo(DataSchemaConstants.BYTES_TYPE);
        assertThat(decimal.baseSchema()).isEqualTo(DataSchema.BYTES_SCHEMA);

        final var uuid = new LogicalSchema(LogicalTypeConstants.UUID_TYPE);
        assertThat(uuid.type()).isEqualTo(DataSchemaConstants.STRING_TYPE);
        assertThat(uuid.baseSchema()).isEqualTo(DataSchema.STRING_SCHEMA);
    }

    @Test
    @DisplayName("Equality distinguishes decimal parameters and never equals a bare primitive")
    void equalitySemantics() {
        final var reflexive = new LogicalSchema(new DecimalLogicalType(10, 2));
        assertThat(reflexive.equals(reflexive)).isTrue();
        assertThat(new LogicalSchema(new DecimalLogicalType(10, 2)))
                .isEqualTo(new LogicalSchema(new DecimalLogicalType(10, 2)))
                .isNotEqualTo(new LogicalSchema(new DecimalLogicalType(10, 4)))
                .isNotEqualTo(DataSchema.BYTES_SCHEMA);
        assertThat(new LogicalSchema(LogicalTypeConstants.UUID_TYPE))
                .isEqualTo(new LogicalSchema(LogicalTypeConstants.UUID_TYPE))
                .isNotEqualTo(new LogicalSchema(LogicalTypeConstants.DATE_TYPE));
    }

    @Test
    @DisplayName("A logical schema is assignable only from the identical logical type")
    void assignabilityRequiresSameLogicalType() {
        final var decimal = new LogicalSchema(new DecimalLogicalType(10, 2));
        assertThat(decimal.isAssignableFrom(new LogicalSchema(new DecimalLogicalType(10, 2))).isAssignable()).isTrue();
        assertThat(decimal.isAssignableFrom(new LogicalSchema(new DecimalLogicalType(10, 4))).isAssignable()).isFalse();
        assertThat(decimal.isAssignableFrom(DataSchema.BYTES_SCHEMA).isAssignable()).isFalse();
    }

    @Test
    @DisplayName("equals is symmetric between a logical schema and its base primitive")
    void equalsIsSymmetric() {
        final var decimal = new LogicalSchema(new DecimalLogicalType(10, 2));
        final var forward = decimal.equals(DataSchema.BYTES_SCHEMA);
        final var backward = DataSchema.BYTES_SCHEMA.equals(decimal);
        assertThat(forward).isEqualTo(backward).isFalse();
    }

    @Test
    @DisplayName("The type mapper surfaces a logical schema as its representation type")
    void mapsToRepresentationType() {
        assertThat(typeMapper.fromDataSchema(new LogicalSchema(new DecimalLogicalType(10, 2))))
                .isEqualTo(DataString.DATATYPE);
        assertThat(typeMapper.fromDataSchema(new LogicalSchema(LogicalTypeConstants.UUID_TYPE)))
                .isEqualTo(DataString.DATATYPE);
        assertThat(typeMapper.fromDataSchema(new LogicalSchema(LogicalTypeConstants.DATE_TYPE)))
                .isEqualTo(DataInteger.DATATYPE);
        assertThat(typeMapper.fromDataSchema(new LogicalSchema(LogicalTypeConstants.TIME_MICROS_TYPE)))
                .isEqualTo(DataLong.DATATYPE);
    }

    @Test
    @DisplayName("Structural equals reports equal for the same logical type and not-equal for a different type, null, and a bare primitive")
    void structuralEqualsCoversAllBranches() {
        final var decimal = new LogicalSchema(new DecimalLogicalType(10, 2));
        assertThat(decimal.equals(decimal, EqualityFlags.EMPTY).isEqual()).isTrue();
        assertThat(decimal.equals(new LogicalSchema(new DecimalLogicalType(10, 2)), EqualityFlags.EMPTY).isEqual()).isTrue();
        assertThat(decimal.equals(new LogicalSchema(new DecimalLogicalType(10, 4)), EqualityFlags.EMPTY).isNotEqual()).isTrue();
        assertThat(decimal.equals(null, EqualityFlags.EMPTY).isNotEqual()).isTrue();
        assertThat(decimal.equals(DataSchema.BYTES_SCHEMA, EqualityFlags.EMPTY).isNotEqual()).isTrue();
    }

    @Test
    @DisplayName("Equal logical schemas share their hash code")
    void hashCodeIsConsistentWithEquals() {
        assertThat(new LogicalSchema(new DecimalLogicalType(10, 2)))
                .hasSameHashCodeAs(new LogicalSchema(new DecimalLogicalType(10, 2)));
    }

    @Test
    @DisplayName("toString is the logical type name and the getter exposes the underlying logical type")
    void toStringAndGetterExposeLogicalType() {
        final var uuid = new LogicalSchema(LogicalTypeConstants.UUID_TYPE);
        assertThat(uuid.logicalType()).isSameAs(LogicalTypeConstants.UUID_TYPE);
        assertThat(uuid).hasToString("uuid");
        assertThat(new LogicalSchema(new DecimalLogicalType(10, 2))).hasToString("decimal");
    }

    @Test
    @DisplayName("A logical schema is not assignable from a null schema")
    void notAssignableFromNull() {
        assertThat(new LogicalSchema(LogicalTypeConstants.UUID_TYPE).isAssignableFrom(null).isAssignable()).isFalse();
    }

    @Test
    @DisplayName("A decimal may grow its precision at the same scale, but not narrow or change scale")
    void decimalPrecisionWidening() {
        final var d10 = new LogicalSchema(new DecimalLogicalType(10, 2));
        final var d12 = new LogicalSchema(new DecimalLogicalType(12, 2));
        final var d12s3 = new LogicalSchema(new DecimalLogicalType(12, 3));

        assertThat(d12.isAssignableFrom(d10).isAssignable()).as("widening precision").isTrue();
        assertThat(d10.isAssignableFrom(d10).isAssignable()).as("identical").isTrue();
        assertThat(d10.isAssignableFrom(d12).isAssignable()).as("narrowing precision").isFalse();
        assertThat(d12s3.isAssignableFrom(d12).isAssignable()).as("changing scale").isFalse();
    }

    @Test
    @DisplayName("A uint64 schema takes any integer schema, because the notation checks the range of each value")
    void uint64AssignableFromIntegerSchemas() {
        final var uint64 = new LogicalSchema(LogicalTypeConstants.UINT64_TYPE);
        assertThat(uint64.isAssignableFrom(DataSchema.LONG_SCHEMA).isAssignable()).isTrue();
        assertThat(uint64.isAssignableFrom(DataSchema.INTEGER_SCHEMA).isAssignable()).isTrue();
        assertThat(uint64.isAssignableFrom(new LogicalSchema(LogicalTypeConstants.UINT64_TYPE)).isAssignable()).isTrue();
        assertThat(uint64.isAssignableFrom(DataSchema.STRING_SCHEMA).isAssignable()).isFalse();
    }
}
