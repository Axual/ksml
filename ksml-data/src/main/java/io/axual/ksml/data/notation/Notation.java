package io.axual.ksml.data.notation;

/*-
 * ========================LICENSE_START=================================
 * KSML
 * %%
 * Copyright (C) 2021 - 2023 Axual B.V.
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

import io.axual.ksml.data.object.DataObject;
import io.axual.ksml.data.schema.DataSchema;
import io.axual.ksml.data.type.DataType;
import org.apache.kafka.common.serialization.Serde;

import java.util.Set;

/**
 * Describes a data notation used by KSML for serializing/deserializing records and parsing schemas.
 * Implementations provide the default data type, serde creation, and conversion/parsing capabilities.
 */
public interface Notation {
    enum SchemaUsage {
        SCHEMALESS_ONLY,    // Notation only supports schemaless
        SCHEMA_OPTIONAL,    // Notation supports schemaless and schema
        SCHEMA_REQUIRED     // Notation only works with an explicit schema
    }

    /**
     * Indicates the dependence of the notation on a schema. When SCHEMALESS_ONLY, only user types of the form
     * "notation_name" are accepted. When SCHEMA_REQUIRED, only "notation_name:SchemaName" is accepted. In the case of
     * SCHEMA_OPTIONAL, both are accepted.
     *
     * @return the schema usage indicator
     */
    SchemaUsage schemaUsage();

    /**
     * Returns the default data type handled by this notation. This is typically the most
     * natural in-memory representation for data encoded with the notation.
     *
     * @return the default DataType for this notation
     */
    DataType defaultType();

    /**
     * Returns the fully qualified name of this notation, potentially including the vendor prefix
     * when applicable (e.g. "vendor_notation").
     *
     * @return the notation name
     */
    String name();

    /**
     * Returns the name of the notation entry in the runner config, for example {@code protobuf_cf}. Two entries
     * of the same type have the same {@link #name()}, but each has its own entry name. Error texts and the
     * schema cache use it.
     *
     * @return the entry name, or {@link #name()} when the notation has no entry name
     */
    default String entryName() {
        return name();
    }

    /**
     * Returns the default filename extension used for artifacts belonging to this notation
     * (for example, ".avsc", ".proto", ".json").
     *
     * @return the filename extension, or null when none
     */
    String filenameExtension();

    /**
     * Creates a Kafka Serde for the given data type and key/value role.
     *
     * @param type  the data type to serialize/deserialize
     * @param isKey whether the serde will be used for keys (true) or values (false)
     * @return a configured Serde instance
     * @throws RuntimeException when the type is not supported by this notation
     */
    Serde<Object> serde(DataType type, boolean isKey);

    /**
     * A converter that can transform a DataObject into another representation according to a target type.
     */
    interface Converter {
        /**
         * Converts a value into the requested target data type.
         *
         * @param value      the source value
         * @param targetType the desired DataType
         * @return the converted value
         * @throws RuntimeException when the conversion cannot be performed
         */
        DataObject convert(DataObject value, DataType targetType);
    }

    /**
     * Returns the converter used by this notation to transform data between types.
     *
     * @return the Converter instance
     */
    Converter converter();

    /**
     * Responsible for parsing textual schema definitions into DataSchema objects.
     */
    interface SchemaParser {
        /**
         * Parses a schema string within a given context and schema name.
         *
         * @param contextName  a human-readable context or namespace
         * @param schemaName   the logical name of the schema
         * @param schemaString the textual schema definition
         * @return a parsed DataSchema
         * @throws RuntimeException when the schema cannot be parsed
         */
        DataSchema parse(String contextName, String schemaName, String schemaString);
    }

    /**
     * Returns the schema parser used by this notation.
     *
     * @return the SchemaParser instance
     */
    SchemaParser schemaParser();

    /**
     * Finds a schema by its name, in place of the lookup of a file named after the schema.
     */
    interface SchemaLookup {
        /**
         * Finds a schema by its name.
         *
         * @param schemaDirectory the schema directory of KSML
         * @param schemaName      the name of the schema, as the definition gives it
         * @return the schema, or null when the lookup does not know the name
         * @throws RuntimeException when the name is found but the schema can not be used
         */
        DataSchema resolve(String schemaDirectory, String schemaName);
    }

    /**
     * Returns the schema lookup of this notation. KSML asks it first, before it looks for a file
     * named after the schema. The default has no lookup.
     *
     * @return the SchemaLookup instance, or null
     */
    default SchemaLookup schemaLookup() {
        return null;
    }

    /**
     * Checks at startup that this notation can write records of the given type. The default accepts every type.
     *
     * @param type  the data type of the records
     * @param isKey whether the type is for record keys
     * @throws io.axual.ksml.data.exception.DataException when the notation can not write the type
     */
    default void checkWrite(DataType type, boolean isKey) {
    }

    /**
     * Checks at startup that this notation can write records of the given type to a topic. The default calls
     * {@link #checkWrite(DataType, boolean)}.
     *
     * @param type  the data type of the records
     * @param isKey whether the type is for record keys
     * @param topic the resolved name of the topic
     * @throws io.axual.ksml.data.exception.DataException when the notation can not write the type to the topic
     */
    default void checkWrite(DataType type, boolean isKey, String topic) {
        checkWrite(type, isKey);
    }

    /**
     * Checks at startup that this notation can write data of a known source type with the given type, for example an
     * Avro stream that is written to a Protobuf topic. The default accepts every source type.
     *
     * @param type   the data type that is written
     * @param source the data type of the data that comes in
     * @throws io.axual.ksml.data.exception.DataException when the notation can not write data of the source type
     */
    default void checkWriteFrom(DataType type, DataType source) {
    }

    /**
     * Checks that a value, for example the result of a Python function, can be written with the given type. The
     * default accepts every value.
     *
     * @param type  the data type that the value must have
     * @param value the value to check
     * @throws io.axual.ksml.data.exception.DataException when the value can not be written
     */
    default void checkValue(DataType type, DataObject value) {
    }

    /**
     * Reports what a user function lost of the values it got, for example the unknown fields of a Protobuf message.
     * The default reports nothing.
     *
     * @param function the name of the function
     * @param type     the data type of the result
     * @param result   the result of the function
     * @param inputs   the values that the function got
     */
    default void checkFunctionResult(String function, DataType type, DataObject result, DataObject... inputs) {
    }

    /**
     * Returns the header names that the settings of this notation give to schema id headers, for example with
     * {@code apicurio.registry.headers.value.globalId.name}. KSML removes these headers before it writes a record to
     * an output topic, together with the default names of {@link SchemaIdHeaders}.
     *
     * @param isKey true for the names of key headers, false for the names of value headers
     * @return the renamed header names, empty by default
     */
    default Set<String> renamedSchemaIdHeaders(boolean isKey) {
        return Set.of();
    }

    /**
     * Returns whether this notation supports fetching schemas from a remote schema registry.
     * <p>
     * The default implementation returns {@code false}. Notations backed by a schema registry
     * (e.g., Confluent Avro) should override this to return {@code true}.
     *
     * @return {@code true} if {@link #fetchRemoteSchema(String)} is supported
     */
    default boolean supportsRemoteSchema() {
        return false;
    }

    /**
     * Fetches a schema from a remote schema registry by subject name.
     * <p>
     * The default implementation returns {@code null}, indicating that this notation does not
     * support remote schema fetching. Notations backed by a schema registry (e.g., Confluent Avro)
     * should override this method to query the registry for the latest version of the given subject.
     *
     * @param topic the topic name to look up the schema for
     * @param isKey true if we want to look up the topic's key schema, false is we want the value schema
     * @return the fetched DataSchema, or {@code null} if remote fetching is not supported
     * @throws RuntimeException if the schema cannot be fetched
     */
    default DataSchema fetchRemoteSchema(String topic, boolean isKey) {
        return null;
    }
}
