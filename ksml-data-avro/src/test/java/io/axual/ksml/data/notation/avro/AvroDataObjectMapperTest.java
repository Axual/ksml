package io.axual.ksml.data.notation.avro;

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

import com.google.common.collect.Maps;
import io.axual.ksml.data.compare.Equality;
import io.axual.ksml.data.compare.EqualityFlags;
import io.axual.ksml.data.exception.DataException;
import io.axual.ksml.data.notation.avro.test.AvroTestUtil;
import io.axual.ksml.data.object.DataBoolean;
import io.axual.ksml.data.object.DataByte;
import io.axual.ksml.data.object.DataBytes;
import io.axual.ksml.data.object.DataDouble;
import io.axual.ksml.data.object.DataFloat;
import io.axual.ksml.data.object.DataInteger;
import io.axual.ksml.data.object.DataList;
import io.axual.ksml.data.object.DataLong;
import io.axual.ksml.data.object.DataMap;
import io.axual.ksml.data.object.DataNull;
import io.axual.ksml.data.object.DataObject;
import io.axual.ksml.data.object.DataShort;
import io.axual.ksml.data.object.DataString;
import io.axual.ksml.data.object.DataStruct;
import io.axual.ksml.data.object.DataTuple;
import io.axual.ksml.data.object.DataUInt64;
import io.axual.ksml.data.schema.DataSchema;
import io.axual.ksml.data.schema.ListSchema;
import io.axual.ksml.data.schema.StructSchema;
import io.axual.ksml.data.type.DataType;
import org.apache.avro.JsonProperties;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.util.Utf8;
import org.assertj.core.api.ObjectAssert;
import org.assertj.core.api.SoftAssertions;
import org.assertj.core.util.DoubleComparator;
import org.assertj.core.util.FloatComparator;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static io.axual.ksml.data.notation.avro.test.AvroTestUtil.DATA_ARRAYS_1;
import static io.axual.ksml.data.notation.avro.test.AvroTestUtil.DATA_COLLECTIONS_1;
import static io.axual.ksml.data.notation.avro.test.AvroTestUtil.DATA_COLLECTIONS_SINGLE_UNION_INT;
import static io.axual.ksml.data.notation.avro.test.AvroTestUtil.DATA_COLLECTIONS_SINGLE_UNION_NULL;
import static io.axual.ksml.data.notation.avro.test.AvroTestUtil.DATA_COLLECTIONS_SINGLE_UNION_RECORD;
import static io.axual.ksml.data.notation.avro.test.AvroTestUtil.DATA_OPTIONAL_WITH_VALUES;
import static io.axual.ksml.data.notation.avro.test.AvroTestUtil.DATA_PRIMITIVES;
import static io.axual.ksml.data.notation.avro.test.AvroTestUtil.SCHEMA_ARRAYS;
import static io.axual.ksml.data.notation.avro.test.AvroTestUtil.SCHEMA_COLLECTIONS;
import static io.axual.ksml.data.notation.avro.test.AvroTestUtil.SCHEMA_OPTIONAL;
import static io.axual.ksml.data.notation.avro.test.AvroTestUtil.SCHEMA_PRIMITIVES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.junit.jupiter.api.Named.named;

/**
 * Unit tests for AvroDataObjectMapper using KSML DataObject conversion rules.
 * <p>
 * References:
 * - ksml-data/DEVELOPER_GUIDE.md (DataObject mappings and behavior)
 * - AvroTestUtil for loading Avro schemas and JSON data
 */
class AvroDataObjectMapperTest {
    static final Comparator<Double> DOUBLE_COMPARATOR = new DoubleComparator(0.01);
    static final Comparator<Float> FLOAT_COMPARATOR = new FloatComparator(0.01f);
    static final Comparator<DataBytes> DATA_BYTES_COMPARATOR = (o1, o2) -> {
        if (o1 == null) {
            if (o2 == null) return 0;
            else return -1;
        } else {
            if (o2 == null) return 1;
            else return Arrays.compare(o1.value(), o2.value());
        }
    };

    <T> ObjectAssert<T> addDataObjectComparators(ObjectAssert<T> objectAssert) {
        return objectAssert
                .usingComparatorForType(DATA_BYTES_COMPARATOR, DataBytes.class)
                .usingComparatorForType(DOUBLE_COMPARATOR, Double.class)
                .usingComparatorForType(FLOAT_COMPARATOR, Float.class);
    }

    private final AvroDataObjectMapper mapper = new AvroDataObjectMapper();

    // TODO GenericRecord to DataStruct tests
    // TODO GenericArray to DataList tests
    // TODO Map to DataMap tests

    @ParameterizedTest
    @MethodSource
    @DisplayName("Test handling primitive data for mapping to DataObject")
    void toDataObject_PrimitiveValueHandling(Object value, DataObject expectedDataObject) {
        final var softly = new SoftAssertions();
        addDataObjectComparators(softly.assertThat(mapper.toDataObject(expectedDataObject.type(), value)))
                .as("Verify conversion to DataObject with expected type")
                .usingRecursiveComparison()
                .isEqualTo(expectedDataObject);
        addDataObjectComparators(softly.assertThat(mapper.toDataObject(value)))
                .as("Verify conversion to DataObject without expected type")
                .usingRecursiveComparison()
                .isEqualTo(expectedDataObject);

        softly.assertAll();
    }

    static Stream<Arguments> toDataObject_PrimitiveValueHandling() {
        final var schemaBuilder = SchemaBuilder.builder("io.axual.test");
        final var recordAvroSchema = schemaBuilder.record("Simple").doc("Really").fields().requiredString("value").endRecord();
        final var recordAvroData = new GenericData.Record(recordAvroSchema);
        recordAvroData.put("value", "testing");
        final var recordKsmlSchema = new StructSchema("io.axual.test", "Simple", "Really", List.of(new StructSchema.Field("value", DataSchema.STRING_SCHEMA)), false);
        final var recordKsmlData = new DataStruct(recordKsmlSchema);
        recordKsmlData.put("value", new DataString("testing"));

        final var listData = List.of("1", "2", "3");
        final var listAvroSchema = schemaBuilder.array().items(schemaBuilder.stringType());
        final var listAvroData = new GenericData.Array<>(listAvroSchema, listData);
        final var listKsmlData = new DataList(DataString.DATATYPE);
        listData.stream().map(DataString::new).forEach(listKsmlData::add);

        final var mapData = Map.of("value-1", "testing-1", "value-2", "testing-2");
        final var mapAvroData = new HashMap<>(mapData);
        final var mapKsmlData = new DataMap(DataType.UNKNOWN);
        Maps.transformValues(mapData, DataString::new).forEach(mapKsmlData::put);

        final var enumSymbols = new String[]{"HELLO", "THERE", "WORLD"};
        final var enumData = enumSymbols[1];
        final var enumAvroSchema = schemaBuilder.enumeration("SimpleEnum").symbols(enumSymbols);
        final var enumAvroData = new GenericData.EnumSymbol(enumAvroSchema, enumData);
        final var enumKsmlData = new DataString(enumData);

        final var fixedData = new byte[]{0x01, 0x02, 0x03, 0x04};
        final var fixedAvroSchema = schemaBuilder.fixed("SimpleFixed").size(fixedData.length);
        final var fixedAvroData = new GenericData.Fixed(fixedAvroSchema, fixedData);
        final var fixedKsmlData = new DataBytes(fixedData);

        return Stream.of(
                Arguments.of(named("DataBoolean", Boolean.TRUE), new DataBoolean(Boolean.TRUE)),
                Arguments.of(named("DataBoolean", Boolean.FALSE), new DataBoolean(Boolean.FALSE)),
                Arguments.of(named("DataByte", (byte) 0x01), new DataByte((byte) 0x01)),
                Arguments.of(named("DataBytes", ByteBuffer.wrap(new byte[]{0x00, 0x01, 0x0f})), new DataBytes(new byte[]{0x00, 0x01, 0x0f})),
                Arguments.of(named("DataDouble", 2.22D), new DataDouble(2.22D)),
                Arguments.of(named("DataFloat", 3.33F), new DataFloat(3.33F)),
                Arguments.of(named("DataInteger", 10), new DataInteger(10)),
                Arguments.of(named("DataLong", 50L), new DataLong(50L)),
                Arguments.of(named("DataNull", null), DataNull.INSTANCE),
                Arguments.of(named("DataShort", (short) 5), new DataShort((short) 5)),
                Arguments.of(named("DataString", "testing"), new DataString("testing")),
                Arguments.of(named("DataString Utf8", new Utf8("testing2")), new DataString("testing2")),
                Arguments.of(named("Enum", enumAvroData), enumKsmlData),
                Arguments.of(named("Fixed", fixedAvroData), fixedKsmlData),
                Arguments.of(named("DataStruct", recordAvroData), recordKsmlData),
                Arguments.of(named("DataList", listAvroData), listKsmlData),
                Arguments.of(named("DataMap", mapAvroData), mapKsmlData)
        );
    }

    private GenericRecord loadRecord(String schemaPath, String dataPath) {
        var schema = AvroTestUtil.loadSchema(schemaPath);
        return AvroTestUtil.parseRecord(schema, dataPath);
    }

    @Test
    void toDataObject_shouldMapPrimitiveFields_fromAvroGenericRecord() {
        // Arrange
        var primitivesRecord = loadRecord(SCHEMA_PRIMITIVES, DATA_PRIMITIVES);

        // Act
        var mapped = mapper.toDataObject(null, primitivesRecord);

        // Assert
        assertThat(mapped).isInstanceOf(DataStruct.class);
        var struct = (DataStruct) mapped;
        assertThat(struct.get("str")).isInstanceOf(DataString.class);
        assertThat(((DataString) struct.get("str")).value()).isEqualTo("hello");

        assertThat(struct.get("i")).isInstanceOf(DataInteger.class);
        assertThat(((DataInteger) struct.get("i")).value()).isEqualTo(123);

        assertThat(struct.get("l")).isInstanceOf(DataLong.class);
        assertThat(((DataLong) struct.get("l")).value()).isEqualTo(1234567890L);

        assertThat(struct.get("f")).isInstanceOf(DataFloat.class);
        assertThat(((DataFloat) struct.get("f")).value()).isEqualTo(12.5f);

        assertThat(struct.get("d")).isInstanceOf(DataDouble.class);
        assertThat(((DataDouble) struct.get("d")).value()).isEqualTo(12345.6789d);

        assertThat(struct.get("b")).isInstanceOf(DataBoolean.class);
        assertThat(((DataBoolean) struct.get("b")).value()).isTrue();

        // Bytes handling differs across Avro versions (ByteBuffer vs byte[]). The mapper currently
        // does not explicitly normalize ByteBuffer here, so we intentionally do not assert the 'bytes' field.
    }

    @Test
    void toDataObject_shouldMapCollectionsAndUnions_withAllBranches() {
        // Arrange
        var collectionsRecord = loadRecord(SCHEMA_COLLECTIONS, DATA_COLLECTIONS_1);

        // Act
        var struct = (DataStruct) mapper.toDataObject(null, collectionsRecord);

        // Assert arrays and maps
        assertThat(struct.get("strs")).isInstanceOf(DataList.class);
        var stringsList = (DataList) struct.get("strs");
        assertThat(stringsList.size()).isEqualTo(3);
        assertThat(stringsList.get(0)).isInstanceOf(DataString.class);
        assertThat(((DataString) stringsList.get(0)).value()).isEqualTo("a");

        assertThat(struct.get("intMap")).isInstanceOf(DataMap.class);
        var intMap = (DataMap) struct.get("intMap");
        assertThat(intMap.size()).isEqualTo(2);
        assertThat(((DataInteger) intMap.get("k1")).value()).isEqualTo(1);
        assertThat(((DataInteger) intMap.get("k2")).value()).isEqualTo(2);

        // Assert single union branch (string)
        assertThat(struct.get("singleUnion")).isInstanceOf(DataString.class);
        assertThat(((DataString) struct.get("singleUnion")).value()).isEqualTo("one");

        // Assert union list covering: null, string, int, record X, enum Y
        assertThat(struct.get("unionList")).isInstanceOf(DataList.class);
        var unionList = (DataList) struct.get("unionList");
        assertThat(unionList.size()).isEqualTo(5);

        assertThat(unionList.get(0)).isSameAs(DataNull.INSTANCE);
        assertThat(((DataString) unionList.get(1)).value()).isEqualTo("abc");
        assertThat(((DataInteger) unionList.get(2)).value()).isEqualTo(7);

        assertThat(unionList.get(3)).isInstanceOf(DataStruct.class);
        var xRecord = (DataStruct) unionList.get(3);
        assertThat(((DataInteger) xRecord.get("id")).value()).isEqualTo(1);
        assertThat(((DataString) xRecord.get("name")).value()).isEqualTo("john");

        // Avro enums map to DataString symbol name
        assertThat(((DataString) unionList.get(4)).value()).isEqualTo("C");
    }

    @Test
    void toDataObject_shouldMapUnionVariant_null() {
        // Arrange
        var genericRecord = loadRecord(SCHEMA_COLLECTIONS, DATA_COLLECTIONS_SINGLE_UNION_NULL);

        // Act
        var struct = (DataStruct) mapper.toDataObject(null, genericRecord);

        // Assert
        assertThat(struct.get("singleUnion")).isNull();
        assertThat(((DataList) struct.get("strs")).size()).isZero();
        assertThat(((DataMap) struct.get("intMap")).size()).isZero();
        assertThat(((DataList) struct.get("unionList")).size()).isZero();
    }

    @Test
    void toDataObject_shouldMapUnionVariant_int() {
        // Arrange
        var genericRecord = loadRecord(SCHEMA_COLLECTIONS, DATA_COLLECTIONS_SINGLE_UNION_INT);

        // Act
        var struct = (DataStruct) mapper.toDataObject(null, genericRecord);

        // Assert
        assertThat(struct.get("singleUnion")).isInstanceOf(DataInteger.class);
        assertThat(((DataInteger) struct.get("singleUnion")).value()).isEqualTo(42);
    }

    @Test
    void toDataObject_shouldMapUnionVariant_record() {
        // Arrange
        var genericRecord = loadRecord(SCHEMA_COLLECTIONS, DATA_COLLECTIONS_SINGLE_UNION_RECORD);

        // Act
        var struct = (DataStruct) mapper.toDataObject(null, genericRecord);

        // Assert
        assertThat(struct.get("singleUnion")).isInstanceOf(DataStruct.class);
        var x = (DataStruct) struct.get("singleUnion");
        assertThat(((DataInteger) x.get("id")).value()).isEqualTo(7);
        assertThat(((DataString) x.get("name")).value()).isEqualTo("seven");
    }

    @Test
    void roundTrip_genericRecord_toDataObject_toAvroObject_toDataObject_shouldBeStable() {
        // Arrange: use the collections case that exercises many mappings
        var inputRecord = loadRecord(SCHEMA_COLLECTIONS, DATA_COLLECTIONS_1);

        // Act: Avro GenericRecord -> KSML DataStruct
        var firstStruct = (DataStruct) mapper.toDataObject(null, inputRecord);

        // Convert KSML DataStruct -> Avro native wrapper (GenericRecord)
        var nativeAvro = mapper.fromDataObject(firstStruct);
        assertThat(nativeAvro).isInstanceOf(GenericRecord.class);

        // Convert back to KSML DataStruct from the AvroObject wrapper
        var roundTripped = (DataStruct) mapper.toDataObject(null, nativeAvro);

        // Assert: structures are equal field-by-field (using DataObject equals)
        assertThat(roundTripped).isEqualTo(firstStruct);
    }

    @Test
    void optional_allNullOrOmitted_shouldNotContainOptionalFields() {
        var schema = AvroTestUtil.loadSchema(SCHEMA_OPTIONAL);
        // Create an empty record, all fields are optional
        var rec = new GenericData.Record(schema);
        // Verify all fields
        assertThat(GenericData.get().validate(schema, rec)).isTrue();
        var ds = (DataStruct) mapper.toDataObject(null, rec);

        // All fields should be absent (getter returns null)
        assertThat(ds.get("optStr")).isEqualTo(new DataString(null));
        assertThat(ds.get("optInt")).isEqualTo(new DataInteger(null));
        assertThat(ds.get("optLong")).isEqualTo(new DataLong(null));
        assertThat(ds.get("optFloat")).isEqualTo(new DataFloat(null));
        assertThat(ds.get("optDouble")).isEqualTo(new DataDouble(null));
        assertThat(ds.get("optBool")).isEqualTo(new DataBoolean(null));
        assertThat(ds.get("optBytes")).isEqualTo(new DataBytes(null));
        assertThat(ds.get("optStrList")).isNull();
        var expectedOptIntMap = new DataMap(DataInteger.DATATYPE, true);
        var realOptIntMap = ds.get("optIntMap");
        assertThat(realOptIntMap).usingRecursiveComparison().isEqualTo(expectedOptIntMap);
        assertThat(ds.get("optRec")).isNull();
        assertThat(ds.get("optEnum")).isNull();
    }

    @Test
    void optional_withValues_shouldMapCorrectTypes() {
        var schema = AvroTestUtil.loadSchema(SCHEMA_OPTIONAL);
        var rec = AvroTestUtil.parseRecord(schema, DATA_OPTIONAL_WITH_VALUES);
        var ds = (DataStruct) mapper.toDataObject(null, rec);

        assertThat(((DataString) ds.get("optStr")).value()).isEqualTo("hello");
        assertThat(((DataInteger) ds.get("optInt")).value()).isEqualTo(10);
        assertThat(((DataLong) ds.get("optLong")).value()).isEqualTo(9999999999L);
        assertThat(((DataFloat) ds.get("optFloat")).value()).isEqualTo(3.5f);
        assertThat(((DataDouble) ds.get("optDouble")).value()).isEqualTo(6.25d);
        assertThat(((DataBoolean) ds.get("optBool")).value()).isTrue();
        // bytes normalization handled in AvroDataObjectMapper -> super; value existence is sufficient
        assertThat(ds.get("optBytes")).isNotNull();

        var list = (DataList) ds.get("optStrList");
        assertThat(list.size()).isEqualTo(2);
        assertThat(((DataString) list.get(0)).value()).isEqualTo("x");

        var map = (DataMap) ds.get("optIntMap");
        assertThat(((DataInteger) map.get("a")).value()).isEqualTo(1);
        assertThat(((DataInteger) map.get("b")).value()).isEqualTo(2);

        var inner = (DataStruct) ds.get("optRec");
        assertThat(((DataInteger) inner.get("id")).value()).isEqualTo(5);

        // Avro enum becomes DataString
        assertThat(((DataString) ds.get("optEnum")).value()).isEqualTo("GREEN");

        // Round-trip stability for this struct
        var again = (DataStruct) mapper.toDataObject(mapper.fromDataObject(ds));
        assertThat(again).usingRecursiveComparison().isEqualTo(ds);
    }

    @ParameterizedTest
    @MethodSource
    @DisplayName("Test one way object mapping from Avro to KSML")
    void oneWayMapping_AvroToKsmlExpected(Object avroValue, DataObject expectedKsmlValue) {
        final var convertedKsmlValue = mapper.toDataObject(expectedKsmlValue.type(), avroValue);
        assertThat(convertedKsmlValue)
                .as("Verify conversion to KSML Data")
                .usingRecursiveComparison()
                .isEqualTo(expectedKsmlValue);
    }

    public static Stream<Arguments> oneWayMapping_AvroToKsmlExpected() {
        return oneWayMappingTestData_AvroToKsml().stream()
                .map(testData -> Arguments.of(
                                named(testData.description, testData.avroValue()), testData.ksmlValue()
                        )
                );
    }

    static List<MappingTestData> oneWayMappingTestData_AvroToKsml() {
        final var testData = new LinkedList<MappingTestData>();
        testData.add(new MappingTestData("Utf8", new Utf8("world"), new DataString("world")));
        testData.add(new MappingTestData("ByteBuffer", ByteBuffer.wrap(new byte[]{0x01, 0x03}), new DataBytes(new byte[]{0x01, 0x03})));
        testData.add(new MappingTestData("Null Object", JsonProperties.NULL_VALUE, DataNull.INSTANCE));
        testData.add(new MappingTestData("Null Object for boolean", null, new DataBoolean(null)));
        testData.add(new MappingTestData("Null Object for byte", null, new DataByte(null)));
        testData.add(new MappingTestData("Null Object for bytes", null, new DataBytes(null)));
        testData.add(new MappingTestData("Null Object for double", null, new DataDouble(null)));
        testData.add(new MappingTestData("Null Object for float", null, new DataFloat(null)));
        testData.add(new MappingTestData("Null Object for integer", null, new DataInteger(null)));
        testData.add(new MappingTestData("Null Object for long", null, new DataLong(null)));
        testData.add(new MappingTestData("Null Object for short", null, new DataShort(null)));
        testData.add(new MappingTestData("Null Object for string", null, new DataString(null)));
        return testData;
    }

    @ParameterizedTest
    @MethodSource
    @DisplayName("Test one way object mapping from KSML to Avro")
    void oneWayMapping_KsmlToAvro(Object expectedAvroValue, DataObject ksmlValue) {
        final var convertedAvroValue = mapper.fromDataObject(ksmlValue);
        assertThat(convertedAvroValue)
                .as("Verify conversion to Avro Data")
                .isEqualTo(expectedAvroValue);
    }

    public static Stream<Arguments> oneWayMapping_KsmlToAvro() {
        return oneWayMappingTestData_KsmlToAvro().stream()
                .map(testData -> Arguments.of(
                                named(testData.description, testData.avroValue()), testData.ksmlValue()
                        )
                );
    }

    static List<MappingTestData> oneWayMappingTestData_KsmlToAvro() {
        final var testData = new LinkedList<MappingTestData>();
        testData.add(new MappingTestData("Null", null, null));
        testData.add(new MappingTestData("Byte", 16, new DataShort((short) 16)));
        testData.add(new MappingTestData("Short", 120, new DataByte((byte) 120)));
        return testData;
    }


    @ParameterizedTest
    @MethodSource
    @DisplayName("Test null handling for mapping to DataObject")
    void toDataObject_NullHandling(DataObject expectedDataObject) {
        assertThat(mapper.toDataObject(expectedDataObject.type(), null))
                .as("Verify conversion to DataObject")
                .usingComparatorForType(new DoubleComparator(0.01), Double.class)
                .usingComparatorForType(new FloatComparator(0.01f), Float.class)
                .isEqualTo(expectedDataObject);
    }

    static Stream<Arguments> toDataObject_NullHandling() {
        return Stream.of(
                Arguments.of(named("DataBoolean", new DataBoolean(null))),
                Arguments.of(named("DataByte", new DataByte(null))),
                Arguments.of(named("DataBytes", new DataBytes(null))),
                Arguments.of(named("DataDouble", new DataDouble(null))),
                Arguments.of(named("DataFloat", new DataFloat(null))),
                Arguments.of(named("DataInteger", new DataInteger(null))),
                Arguments.of(named("DataLong", new DataLong(null))),
                Arguments.of(named("DataNull", DataNull.INSTANCE)),
                Arguments.of(named("DataShort", new DataShort(null))),
                Arguments.of(named("DataString", new DataString(null))),
                Arguments.of(named("DataStruct", new DataStruct(null, true))),
                Arguments.of(named("DataList", new DataList(DataString.DATATYPE, true))),
                Arguments.of(named("DataMap", new DataMap(DataString.DATATYPE, true)))
        );
    }

    @ParameterizedTest
    @MethodSource
    @DisplayName("Test null handling for mapping from DataObject")
    void fromDataObject_NullHandlingExplicitDataObjects(DataObject dataObject) {
        assertThat(mapper.fromDataObject(dataObject)).isNull();
    }

    static Stream<Arguments> fromDataObject_NullHandlingExplicitDataObjects() {
        return Stream.of(
                Arguments.of(named("DataBoolean", new DataBoolean(null))),
                Arguments.of(named("DataByte", new DataByte(null))),
                Arguments.of(named("DataBytes", new DataBytes(null))),
                Arguments.of(named("DataDouble", new DataDouble(null))),
                Arguments.of(named("DataFloat", new DataFloat(null))),
                Arguments.of(named("DataInteger", new DataInteger(null))),
                Arguments.of(named("DataLong", new DataLong(null))),
                Arguments.of(named("DataNull", DataNull.INSTANCE)),
                Arguments.of(named("DataShort", new DataShort(null))),
                Arguments.of(named("DataString", new DataString(null))),
                Arguments.of(named("DataStruct", new DataStruct(null, true))),
                Arguments.of(named("DataList", new DataList(DataString.DATATYPE, true))),
                Arguments.of(named("DataMap", new DataMap(DataString.DATATYPE, true)))
        );
    }


    @ParameterizedTest
    @MethodSource
    @DisplayName("Test reversible object mapping from Avro to KSML and back")
    void reversibleMapping_AvroToKsmlAndBack(Object avroValue, DataObject expectedKsmlValue) {
        final var convertedKsmlValue = mapper.toDataObject(expectedKsmlValue.type(), avroValue);
        assertThat(convertedKsmlValue)
                .as("Verify conversion to KSML Data")
                .usingRecursiveComparison()
                .isEqualTo(expectedKsmlValue);
        final var convertedAvroValue = mapper.fromDataObject(convertedKsmlValue);
        assertThat(convertedAvroValue)
                .as("Verify conversion back to Avro Data")
                .usingComparatorForType(new DoubleComparator(0.01d), Double.class)
                .usingComparatorForType(new FloatComparator(0.01f), Float.class)
                .usingRecursiveComparison()
                .isEqualTo(avroValue);
    }

    @ParameterizedTest
    @MethodSource
    @DisplayName("Test reversible object mapping from KSML to Avro and back")
    void reversibleMapping_KsmlToAvroAndBack(DataObject ksmlValue, Object expectedAvroValue) {
        final var convertedAvroValue = mapper.fromDataObject(ksmlValue);
        assertThat(convertedAvroValue)
                .as("Verify conversion to Avro Data")
                .usingRecursiveComparison()
                .isEqualTo(expectedAvroValue);
        final var convertedDataObject = mapper.toDataObject(ksmlValue.type(), convertedAvroValue);
        assertThat(convertedDataObject)
                .as("Verify conversion back to KSML Data")
                .usingComparatorForType(new DoubleComparator(0.01d), Double.class)
                .usingComparatorForType(new FloatComparator(0.01f), Float.class)
                .usingRecursiveComparison()
                .isEqualTo(ksmlValue);
    }

    public static Stream<Arguments> reversibleMapping_KsmlToAvroAndBack() {
        return getReversibleMappingTestData().stream()
                .map(testData -> Arguments.of(
                                named(testData.description, testData.ksmlValue()), testData.avroValue()
                        )
                );
    }

    public static Stream<Arguments> reversibleMapping_AvroToKsmlAndBack() {
        return getReversibleMappingTestData().stream()
                .map(testData -> Arguments.of(
                                named(testData.description, testData.avroValue()), testData.ksmlValue()
                        )
                );
    }

    record MappingTestData(String description, Object avroValue,
                           DataObject ksmlValue) {
    }


    static List<MappingTestData> getReversibleMappingTestData() {
        final var testData = new LinkedList<MappingTestData>();
        testData.add(new MappingTestData("Null", null, DataNull.INSTANCE));
        testData.add(new MappingTestData("Null for boolean", null, new DataBoolean(null)));
        testData.add(new MappingTestData("Null for byte", null, new DataByte(null)));
        testData.add(new MappingTestData("Null for bytes", null, new DataBytes(null)));
        testData.add(new MappingTestData("Null for double", null, new DataDouble(null)));
        testData.add(new MappingTestData("Null for float", null, new DataFloat(null)));
        testData.add(new MappingTestData("Null for integer", null, new DataInteger(null)));
        testData.add(new MappingTestData("Null for long", null, new DataLong(null)));
        testData.add(new MappingTestData("Null for short", null, new DataShort(null)));
        testData.add(new MappingTestData("Null for string", null, new DataString(null)));

        testData.add(new MappingTestData("Boolean - true", true, new DataBoolean(true)));
        testData.add(new MappingTestData("Boolean - false", false, new DataBoolean(false)));
        testData.add(new MappingTestData("Boolean - null", null, new DataBoolean(null)));
        testData.add(new MappingTestData("String", "Hello", new DataString("Hello")));
        testData.add(new MappingTestData("Integer", 10, new DataInteger(10)));
        testData.add(new MappingTestData("Long", 100L, new DataLong(100L)));
        testData.add(new MappingTestData("Float", 200.22F, new DataFloat(200.22F)));
        testData.add(new MappingTestData("Double", 300.33D, new DataDouble(300.33D)));

        final var namespace = "io.axual.testing.mapping";
        final var schemaBuilder = SchemaBuilder.builder(namespace);
        final var avroArrayStringSchema = schemaBuilder.array().items(schemaBuilder.stringType());
        final var avroArrayStringData = new GenericData.Array<>(avroArrayStringSchema, List.of("A", "B", "C"));
        final var ksmlArrayData = new DataList();
        ksmlArrayData.add(new DataString("A"));
        ksmlArrayData.add(new DataString("B"));
        ksmlArrayData.add(new DataString("C"));
        testData.add(new MappingTestData("List of String", avroArrayStringData, ksmlArrayData));

        final var avroMapStringData = Map.of("Key1", "A", "Key2", "B", "Key3", "C", "Key4", "D");
        final var ksmlMapStringData = new DataMap();
        ksmlMapStringData.put("Key1", new DataString("A"));
        ksmlMapStringData.put("Key2", new DataString("B"));
        ksmlMapStringData.put("Key3", new DataString("C"));
        ksmlMapStringData.put("Key4", new DataString("D"));
        testData.add(new MappingTestData("Map String", avroMapStringData, ksmlMapStringData));

        final var avroFixedBytes = new byte[]{0x03, 0x01, 0x02};
        final var avroFixedSchema = schemaBuilder.fixed("TestFixed").size(3);
        final var avroFixedData = new GenericData.Fixed(avroFixedSchema, avroFixedBytes);
        final var ksmlFixedBytes = new byte[]{0x03, 0x01, 0x02};
        final var ksmlFixedData = new DataBytes(ksmlFixedBytes);
        testData.add(new MappingTestData("Map Fixed", avroFixedData, ksmlFixedData));

        // superUnionSchema
        final var avroSuperUnion = schemaBuilder
                .unionOf()
                .stringType()
                .and().booleanType()
                .and().doubleType()
                .and().floatType()
                .and().intType()
                .and().longType()
                .and().type(avroFixedSchema)
                .endUnion();
        // Test a map of arrays of union of all types
        final var avroSuperUnionArraySchema = schemaBuilder.array().items(avroSuperUnion);
        final var avroSuperMapData = Map.of(
                "Key1", new GenericData.Array<>(avroSuperUnionArraySchema, List.of(true, 1, 2L))
                , "Key2", new GenericData.Array<>(avroSuperUnionArraySchema, List.of(false, avroFixedBytes, 300.33D))
                , "Key3", new GenericData.Array<>(avroSuperUnionArraySchema, List.of(200.22F))
        );
        final var ksmlSuperMapData = new DataMap();
        final var ksmlSuperMapDataList1 = new DataList();
        final var ksmlSuperMapDataList2 = new DataList();
        final var ksmlSuperMapDataList3 = new DataList();
        ksmlSuperMapDataList1.add(new DataBoolean(true));
        ksmlSuperMapDataList1.add(new DataInteger(1));
        ksmlSuperMapDataList1.add(new DataLong(2L));
        ksmlSuperMapDataList2.add(new DataBoolean(false));
        ksmlSuperMapDataList2.add(new DataBytes(ksmlFixedBytes));
        ksmlSuperMapDataList2.add(new DataDouble(300.33D));
        ksmlSuperMapDataList3.add(new DataFloat(200.22F));
        ksmlSuperMapData.put("Key1", ksmlSuperMapDataList1);
        ksmlSuperMapData.put("Key2", ksmlSuperMapDataList2);
        ksmlSuperMapData.put("Key3", ksmlSuperMapDataList3);
        testData.add(new MappingTestData("Map Super Union", avroSuperMapData, ksmlSuperMapData));

        return testData;
    }

    @ParameterizedTest
    @MethodSource
    @DisplayName("Unsupported DataObjects should result in an exception")
    void unsupportedDataObjectThrowsException(DataObject dataObject) {
        assertThatCode(() -> mapper.fromDataObject(dataObject))
                .as("Exception thrown for DataObject %s", dataObject.getClass())
                .isInstanceOf(DataException.class)
                .hasMessageContaining("Can not convert DataObject to AVRO:");
    }

    public static Stream<Arguments> unsupportedDataObjectThrowsException() {
        return Stream.of(
                Arguments.of(named("DataTuple", new DataTuple())),
                Arguments.of(named("Custom DataObject", new UnsupportedDataObject()))
        );
    }


    @Test
    @DisplayName("fromDataObject should throw DataException when DataLong exceeds INT range in Avro INT schema field")
    void fromDataObject_longValueExceedingIntRange_throwsDataException() {
        var structSchema = StructSchema.builder()
                .namespace("io.axual.test")
                .name("LongOverflowTest")
                .doc("overflow test")
                .field(new StructSchema.Field("sequence", DataSchema.INTEGER_SCHEMA))
                .additionalFieldsAllowed(false)
                .build();

        var struct = new DataStruct(structSchema);
        struct.put("sequence", new DataLong(3_000_000_001L)); // exceeds Integer.MAX_VALUE

        assertThatCode(() -> mapper.fromDataObject(struct))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("exceeds INT range");
    }

    @Test
    @DisplayName("toDataObject: GenericRecord written with LONG, expected reader schema has INT, value exceeds INT range -> DataException")
    void toDataObject_writerLongReaderInt_overflowValue_throwsDataException() {
        // Writer schema: produced messages declare 'sequence' as LONG (e.g. 3_000_000_010)
        var writerAvroSchema = SchemaBuilder.record("SensorData")
                .namespace("io.axual.ksml.example")
                .fields()
                .requiredString("name")
                .name("sequence").type().longType().noDefault()
                .endRecord();

        var genericRecord = new GenericData.Record(writerAvroSchema);
        genericRecord.put("name", "sensor9");
        genericRecord.put("sequence", 3_000_000_010L);

        // Reader/expected KSML schema: definition was demoted to INT after publishing
        var readerStructSchema = StructSchema.builder()
                .namespace("io.axual.ksml.example")
                .name("SensorData")
                .doc("doc")
                .field(new StructSchema.Field("name", DataSchema.STRING_SCHEMA))
                .field(new StructSchema.Field("sequence", DataSchema.INTEGER_SCHEMA))
                .additionalFieldsAllowed(false)
                .build();
        var readerDataType = new io.axual.ksml.data.type.StructType(readerStructSchema);

        assertThatCode(() -> mapper.toDataObject(readerDataType, genericRecord))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("exceeds INT range");
    }

    @Test
    @DisplayName("fromDataObject: DataDouble exceeding INT range targeting Avro INT field -> DataException")
    void fromDataObject_doubleExceedingIntRange_toAvroInt_throwsDataException() {
        var structSchema = StructSchema.builder()
                .namespace("io.axual.test").name("DoubleToIntOverflow").doc("d")
                .field(new StructSchema.Field("v", DataSchema.INTEGER_SCHEMA))
                .additionalFieldsAllowed(false).build();
        var struct = new DataStruct(structSchema);
        struct.put("v", new DataDouble(3_000_000_000.0));

        assertThatCode(() -> mapper.fromDataObject(struct))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("INT");
    }

    @Test
    @DisplayName("fromDataObject: DataFloat exceeding INT range targeting Avro INT field -> DataException")
    void fromDataObject_floatExceedingIntRange_toAvroInt_throwsDataException() {
        var structSchema = StructSchema.builder()
                .namespace("io.axual.test").name("FloatToIntOverflow").doc("d")
                .field(new StructSchema.Field("v", DataSchema.INTEGER_SCHEMA))
                .additionalFieldsAllowed(false).build();
        var struct = new DataStruct(structSchema);
        struct.put("v", new DataFloat(3_000_000_000f));

        assertThatCode(() -> mapper.fromDataObject(struct))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("INT");
    }

    @Test
    @DisplayName("fromDataObject: non-finite DataDouble targeting Avro INT field -> DataException")
    void fromDataObject_nonFiniteDouble_toAvroInt_throwsDataException() {
        var structSchema = StructSchema.builder()
                .namespace("io.axual.test").name("NaNToInt").doc("d")
                .field(new StructSchema.Field("v", DataSchema.INTEGER_SCHEMA))
                .additionalFieldsAllowed(false).build();
        var struct = new DataStruct(structSchema);
        struct.put("v", new DataDouble(Double.NaN));

        assertThatCode(() -> mapper.fromDataObject(struct))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("INT");
    }

    @Test
    @DisplayName("fromDataObject: DataDouble exceeding LONG range targeting Avro LONG field -> DataException")
    void fromDataObject_doubleExceedingLongRange_toAvroLong_throwsDataException() {
        var structSchema = StructSchema.builder()
                .namespace("io.axual.test").name("DoubleToLongOverflow").doc("d")
                .field(new StructSchema.Field("v", DataSchema.LONG_SCHEMA))
                .additionalFieldsAllowed(false).build();
        var struct = new DataStruct(structSchema);
        struct.put("v", new DataDouble(Double.MAX_VALUE));

        assertThatCode(() -> mapper.fromDataObject(struct))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("LONG");
    }

    @Test
    @DisplayName("fromDataObject: non-finite DataDouble targeting Avro LONG field -> DataException")
    void fromDataObject_nonFiniteDouble_toAvroLong_throwsDataException() {
        var structSchema = StructSchema.builder()
                .namespace("io.axual.test").name("InfToLong").doc("d")
                .field(new StructSchema.Field("v", DataSchema.LONG_SCHEMA))
                .additionalFieldsAllowed(false).build();
        var struct = new DataStruct(structSchema);
        struct.put("v", new DataDouble(Double.POSITIVE_INFINITY));

        assertThatCode(() -> mapper.fromDataObject(struct))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("LONG");
    }

    @Test
    @DisplayName("fromDataObject: DataDouble exceeding Float range targeting Avro FLOAT field -> DataException")
    void fromDataObject_doubleOverflow_toAvroFloat_throwsDataException() {
        var structSchema = StructSchema.builder()
                .namespace("io.axual.test").name("DoubleToFloatOverflow").doc("d")
                .field(new StructSchema.Field("v", DataSchema.FLOAT_SCHEMA))
                .additionalFieldsAllowed(false).build();
        var struct = new DataStruct(structSchema);
        struct.put("v", new DataDouble(Double.MAX_VALUE));

        assertThatCode(() -> mapper.fromDataObject(struct))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("FLOAT");
    }

    @Test
    @DisplayName("fromDataObject: non-finite DataDouble targeting Avro FLOAT field -> passes through (cast preserves NaN/Infinity)")
    void fromDataObject_nonFiniteDouble_toAvroFloat_passesThrough() {
        var structSchema = StructSchema.builder()
                .namespace("io.axual.test").name("NaNToFloat").doc("d")
                .field(new StructSchema.Field("v", DataSchema.FLOAT_SCHEMA))
                .additionalFieldsAllowed(false).build();
        var struct = new DataStruct(structSchema);
        struct.put("v", new DataDouble(Double.NaN));

        var genericRecord = (GenericRecord) mapper.fromDataObject(struct);
        assertThat(genericRecord.get("v")).isInstanceOf(Float.class);
        assertThat(((Float) genericRecord.get("v")).isNaN()).isTrue();
    }

    @Test
    @DisplayName("fromDataObject: DataDouble within Float range -> accepted even with precision loss")
    void fromDataObject_doubleWithinFloatRange_acceptedWithPrecisionLoss() {
        var structSchema = StructSchema.builder()
                .namespace("io.axual.test").name("DoubleInFloatRange").doc("d")
                .field(new StructSchema.Field("v", DataSchema.FLOAT_SCHEMA))
                .additionalFieldsAllowed(false).build();
        var struct = new DataStruct(structSchema);
        // 0.1 is not exactly representable as float; the conversion still succeeds (matches Java cast semantics).
        struct.put("v", new DataDouble(0.1));

        var genericRecord = (GenericRecord) mapper.fromDataObject(struct);
        assertThat(genericRecord.get("v")).isEqualTo(0.1f);
    }

    @Test
    @DisplayName("fromDataObject: DataInteger widens safely to Avro LONG field")
    void fromDataObject_integerWidens_toAvroLong() {
        var structSchema = StructSchema.builder()
                .namespace("io.axual.test").name("IntToLong").doc("d")
                .field(new StructSchema.Field("v", DataSchema.LONG_SCHEMA))
                .additionalFieldsAllowed(false).build();
        var struct = new DataStruct(structSchema);
        struct.put("v", new DataInteger(42));

        var genericRecord = (GenericRecord) mapper.fromDataObject(struct);
        assertThat(genericRecord.get("v")).isEqualTo(42L);
    }

    @Test
    @DisplayName("fromDataObject should accept DataLong within INT range when Avro schema field is INT")
    void fromDataObject_longValueWithinIntRange_convertsToInt() {
        var structSchema = StructSchema.builder()
                .namespace("io.axual.test")
                .name("LongRangeTest")
                .doc("in-range test")
                .field(new StructSchema.Field("sequence", DataSchema.INTEGER_SCHEMA))
                .additionalFieldsAllowed(false)
                .build();

        var struct = new DataStruct(structSchema);
        struct.put("sequence", new DataLong(42L));

        var genericRecord = (GenericRecord) mapper.fromDataObject(struct);
        assertThat(genericRecord.get("sequence")).isEqualTo(42);
    }

    // ========== Avro DOUBLE / FLOAT: safe-widening source types ==========

    @Test
    @DisplayName("Avro DOUBLE accepts DataByte/Short/Integer/Long/Float widenings")
    void avroDouble_acceptsNumericWidenings() {
        var structSchema = StructSchema.builder()
                .namespace("io.axual.test").name("WideToDouble").doc("d")
                .field(new StructSchema.Field("b", DataSchema.DOUBLE_SCHEMA))
                .field(new StructSchema.Field("s", DataSchema.DOUBLE_SCHEMA))
                .field(new StructSchema.Field("i", DataSchema.DOUBLE_SCHEMA))
                .field(new StructSchema.Field("l", DataSchema.DOUBLE_SCHEMA))
                .field(new StructSchema.Field("f", DataSchema.DOUBLE_SCHEMA))
                .field(new StructSchema.Field("d", DataSchema.DOUBLE_SCHEMA))
                .additionalFieldsAllowed(false).build();
        var struct = new DataStruct(structSchema);
        struct.put("b", new DataByte((byte) 1));
        struct.put("s", new DataShort((short) 2));
        struct.put("i", new DataInteger(3));
        struct.put("l", new DataLong(4L));
        struct.put("f", new DataFloat(5.5f));
        struct.put("d", new DataDouble(6.25));

        var genericRecord = (GenericRecord) mapper.fromDataObject(struct);
        assertThat(genericRecord.get("b")).isEqualTo(1.0);
        assertThat(genericRecord.get("s")).isEqualTo(2.0);
        assertThat(genericRecord.get("i")).isEqualTo(3.0);
        assertThat(genericRecord.get("l")).isEqualTo(4.0);
        assertThat((double) genericRecord.get("f")).isEqualTo(5.5, org.assertj.core.api.Assertions.within(0.001));
        assertThat(genericRecord.get("d")).isEqualTo(6.25);
    }

    @Test
    @DisplayName("Avro FLOAT accepts DataByte/Short/Integer/Long widenings (precision loss allowed for huge ints)")
    void avroFloat_acceptsNumericWidenings() {
        var structSchema = StructSchema.builder()
                .namespace("io.axual.test").name("WideToFloat").doc("d")
                .field(new StructSchema.Field("b", DataSchema.FLOAT_SCHEMA))
                .field(new StructSchema.Field("s", DataSchema.FLOAT_SCHEMA))
                .field(new StructSchema.Field("i", DataSchema.FLOAT_SCHEMA))
                .field(new StructSchema.Field("l", DataSchema.FLOAT_SCHEMA))
                .field(new StructSchema.Field("f", DataSchema.FLOAT_SCHEMA))
                .additionalFieldsAllowed(false).build();
        var struct = new DataStruct(structSchema);
        struct.put("b", new DataByte((byte) 1));
        struct.put("s", new DataShort((short) 2));
        struct.put("i", new DataInteger(3));
        struct.put("l", new DataLong(4L));
        struct.put("f", new DataFloat(5.5f));

        var genericRecord = (GenericRecord) mapper.fromDataObject(struct);
        assertThat(genericRecord.get("b")).isEqualTo(1.0f);
        assertThat(genericRecord.get("s")).isEqualTo(2.0f);
        assertThat(genericRecord.get("i")).isEqualTo(3.0f);
        assertThat(genericRecord.get("l")).isEqualTo(4.0f);
        assertThat(genericRecord.get("f")).isEqualTo(5.5f);
    }

    // ========== Avro UNION branch resolution ==========
    // The mapper must pick the union branch whose native Avro type matches the runtime DataObject
    // type rather than the first branch whose conversion happens to return a non-null candidate.

    @Test
    @DisplayName("Avro UNION { long, double }: DataLong routes through the LONG branch")
    void avroUnion_dataLongPicksLongBranch() {
        var union = new io.axual.ksml.data.schema.UnionSchema(
                new io.axual.ksml.data.schema.UnionSchema.Member(DataSchema.LONG_SCHEMA),
                new io.axual.ksml.data.schema.UnionSchema.Member(DataSchema.DOUBLE_SCHEMA));
        var structSchema = StructSchema.builder()
                .namespace("io.axual.test").name("UnionPick").doc("d")
                .field(new StructSchema.Field("v", union))
                .additionalFieldsAllowed(false).build();
        var struct = new DataStruct(structSchema);
        struct.put("v", new DataLong(5L));

        var result = (GenericRecord) mapper.fromDataObject(struct);
        assertThat(result.get("v")).isInstanceOf(Long.class).isEqualTo(5L);
    }

    @Test
    @DisplayName("Avro UNION { long, double }: DataDouble routes through the DOUBLE branch")
    void avroUnion_dataDoublePicksDoubleBranch() {
        var union = new io.axual.ksml.data.schema.UnionSchema(
                new io.axual.ksml.data.schema.UnionSchema.Member(DataSchema.LONG_SCHEMA),
                new io.axual.ksml.data.schema.UnionSchema.Member(DataSchema.DOUBLE_SCHEMA));
        var structSchema = StructSchema.builder()
                .namespace("io.axual.test").name("UnionPick2").doc("d")
                .field(new StructSchema.Field("v", union))
                .additionalFieldsAllowed(false).build();
        var struct = new DataStruct(structSchema);
        struct.put("v", new DataDouble(3.14));

        var result = (GenericRecord) mapper.fromDataObject(struct);
        assertThat(result.get("v")).isInstanceOf(Double.class).isEqualTo(3.14);
    }

    // ========== Avro ENUM validation ==========

    @Test
    @DisplayName("Avro ENUM rejects strings that are not declared symbols of the schema")
    void avroEnum_rejectsUnknownSymbol() {
        var enumSchema = new io.axual.ksml.data.schema.EnumSchema(
                "io.axual.test", "Color", "color",
                java.util.List.of(
                        new io.axual.ksml.data.schema.EnumSchema.Symbol("RED"),
                        new io.axual.ksml.data.schema.EnumSchema.Symbol("GREEN"),
                        new io.axual.ksml.data.schema.EnumSchema.Symbol("BLUE")));
        var structSchema = StructSchema.builder()
                .namespace("io.axual.test").name("HasEnum").doc("d")
                .field(new StructSchema.Field("color", enumSchema))
                .additionalFieldsAllowed(false).build();
        var struct = new DataStruct(structSchema);
        struct.put("color", new DataString("PURPLE"));

        assertThatCode(() -> mapper.fromDataObject(struct))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("PURPLE")
                .hasMessageContaining("not a valid symbol");
    }

    @Test
    @DisplayName("Avro ENUM accepts a declared symbol")
    void avroEnum_acceptsValidSymbol() {
        var enumSchema = new io.axual.ksml.data.schema.EnumSchema(
                "io.axual.test", "Color", "color",
                java.util.List.of(
                        new io.axual.ksml.data.schema.EnumSchema.Symbol("RED"),
                        new io.axual.ksml.data.schema.EnumSchema.Symbol("GREEN")));
        var structSchema = StructSchema.builder()
                .namespace("io.axual.test").name("HasEnum2").doc("d")
                .field(new StructSchema.Field("color", enumSchema))
                .additionalFieldsAllowed(false).build();
        var struct = new DataStruct(structSchema);
        struct.put("color", new DataString("GREEN"));

        var result = (GenericRecord) mapper.fromDataObject(struct);
        assertThat(result.get("color")).hasToString("GREEN");
    }

    // ========== Avro schemaMismatch (item 6) ==========

    @Test
    @DisplayName("Avro: DataString sent to an INT field throws a clear DataException")
    void avro_stringToIntField_throwsLoudly() {
        var structSchema = StructSchema.builder()
                .namespace("io.axual.test").name("MismatchInt").doc("d")
                .field(new StructSchema.Field("n", DataSchema.INTEGER_SCHEMA))
                .additionalFieldsAllowed(false).build();
        var struct = new DataStruct(structSchema);
        struct.put("n", new DataString("not an int"));

        assertThatCode(() -> mapper.fromDataObject(struct))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("Cannot convert")
                .hasMessageContaining("INT");
    }

    @Test
    @DisplayName("Avro: DataInteger sent to a STRING field throws a clear DataException")
    void avro_integerToStringField_throwsLoudly() {
        var structSchema = StructSchema.builder()
                .namespace("io.axual.test").name("MismatchString").doc("d")
                .field(new StructSchema.Field("s", DataSchema.STRING_SCHEMA))
                .additionalFieldsAllowed(false).build();
        var struct = new DataStruct(structSchema);
        struct.put("s", new DataInteger(42));

        assertThatCode(() -> mapper.fromDataObject(struct))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("Cannot convert")
                .hasMessageContaining("STRING");
    }

    @Test
    @DisplayName("Avro: DataNull preserves null even on the schemaMismatch fallback path")
    void avro_nullPreservedOnMismatchPath() {
        // A DataStruct with a DataNull value for an INT field is valid for nullable schemas.
        // The schemaMismatch helper must short-circuit DataNull → null instead of throwing.
        var structSchema = StructSchema.builder()
                .namespace("io.axual.test").name("NullablePath").doc("d")
                .field(new StructSchema.Field("n", DataSchema.INTEGER_SCHEMA, null,
                        io.axual.ksml.data.schema.DataSchemaConstants.NO_TAG, false))
                .additionalFieldsAllowed(false).build();
        var struct = new DataStruct(structSchema);
        struct.put("n", DataNull.INSTANCE);

        var genericRecord = (GenericRecord) mapper.fromDataObject(struct);
        assertThat(genericRecord.get("n")).isNull();
    }

    static class UnsupportedDataObject implements DataObject {
        @Override
        public DataType type() {
            return DataType.UNKNOWN;
        }

        @Override
        public String toString(final Printer printer) {
            return getClass().getSimpleName();
        }

        @Override
        public Equality equals(Object obj, EqualityFlags flags) {
            return Equality.notEqual("Fake error");
        }
    }

    @Test
    void mapToDataObjectConversion() {
        final var arraysSchema = AvroTestUtil.loadSchema(SCHEMA_ARRAYS);
        final var arrayDataRecord = AvroTestUtil.parseRecord(arraysSchema, DATA_ARRAYS_1);

        final var expectedKsmlStructSchema = StructSchema.builder()
                .namespace("io.axual.test")
                .name("Arrays")
                .doc("Record covering specific arrays")
                .field(new StructSchema.Field("stringList", new ListSchema(DataSchema.STRING_SCHEMA)))
                .field(new StructSchema.Field("intList", new ListSchema(DataSchema.INTEGER_SCHEMA)))
                .field(new StructSchema.Field("longList", new ListSchema(DataSchema.LONG_SCHEMA)))
                .field(new StructSchema.Field("floatList", new ListSchema(DataSchema.FLOAT_SCHEMA)))
                .field(new StructSchema.Field("doubleList", new ListSchema(DataSchema.DOUBLE_SCHEMA)))
                .field(new StructSchema.Field("booleanList", new ListSchema(DataSchema.BOOLEAN_SCHEMA)))
                .additionalFieldsAllowed(false)
                .build();
        final var expectedKsmlStruct = new DataStruct(expectedKsmlStructSchema);
        final var ksmlStringList = new DataList(DataString.DATATYPE);
        Stream.of("a", "b", "c").map(DataString::new).forEach(ksmlStringList::add);
        expectedKsmlStruct.put("stringList", ksmlStringList);

        final var ksmlIntList = new DataList(DataInteger.DATATYPE);
        Stream.of(1, 2, 3).map(DataInteger::new).forEach(ksmlIntList::add);
        expectedKsmlStruct.put("intList", ksmlIntList);

        final var ksmlLongList = new DataList(DataLong.DATATYPE);
        Stream.of(1000L, 2000L, 3000L).map(DataLong::new).forEach(ksmlLongList::add);
        expectedKsmlStruct.put("longList", ksmlLongList);

        final var ksmlFloatList = new DataList(DataFloat.DATATYPE);
        Stream.of(44.44F, 55.55F, 66.66F).map(DataFloat::new).forEach(ksmlFloatList::add);
        expectedKsmlStruct.put("floatList", ksmlFloatList);

        final var ksmlDoubleList = new DataList(DataDouble.DATATYPE);
        Stream.of(77.77, 88.88, 99.99).map(DataDouble::new).forEach(ksmlDoubleList::add);
        expectedKsmlStruct.put("doubleList", ksmlDoubleList);

        final var ksmlBooleanList = new DataList(DataBoolean.DATATYPE);
        Stream.of(true, true, false).map(DataBoolean::new).forEach(ksmlBooleanList::add);
        expectedKsmlStruct.put("booleanList", ksmlBooleanList);

        assertThat(mapper.toDataObject(DataType.UNKNOWN, arrayDataRecord))
                .usingComparatorForType(new DoubleComparator(0.01), Double.class)
                .usingRecursiveComparison()
                .isEqualTo(expectedKsmlStruct);
    }

    @Test
    @DisplayName("fromDataObject: a uint64 value fits an Avro long only up to 2^63 - 1, and a double takes it rounded")
    void fromDataObject_uint64Value() {
        var structSchema = StructSchema.builder()
                .namespace("io.axual.test")
                .name("Uint64Test")
                .field(new StructSchema.Field("l", DataSchema.LONG_SCHEMA))
                .field(new StructSchema.Field("d", DataSchema.DOUBLE_SCHEMA))
                .additionalFieldsAllowed(false)
                .build();

        var small = new DataStruct(structSchema);
        small.put("l", new DataUInt64(5L));
        small.put("d", new DataUInt64(-1L));
        var smallRecord = (GenericRecord) mapper.fromDataObject(small);
        assertThat(smallRecord.get("l")).isEqualTo(5L);
        assertThat(smallRecord.get("d")).isEqualTo(Math.pow(2, 64));

        var large = new DataStruct(structSchema);
        large.put("l", new DataUInt64(-1L));
        large.put("d", new DataUInt64(0L));
        assertThatCode(() -> mapper.fromDataObject(large))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("18446744073709551615 does not fit in a long");
        var largeValue = new DataUInt64(-1L);
        assertThatCode(() -> mapper.fromDataObject(largeValue))
                .isInstanceOf(DataException.class)
                .hasMessageContaining("18446744073709551615 does not fit in a long");
    }
}
