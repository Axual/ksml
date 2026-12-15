package io.axual.ksml.data.mapper;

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

import io.axual.ksml.data.exception.DataException;
import io.axual.ksml.data.object.DataBoolean;
import io.axual.ksml.data.object.DataByte;
import io.axual.ksml.data.object.DataBytes;
import io.axual.ksml.data.object.DataDouble;
import io.axual.ksml.data.object.DataEnum;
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
import io.axual.ksml.data.schema.MapSchema;
import io.axual.ksml.data.schema.StructSchema;
import io.axual.ksml.data.type.DataType;
import io.axual.ksml.data.type.ListType;
import io.axual.ksml.data.type.MapType;
import io.axual.ksml.data.type.StructType;
import io.axual.ksml.data.type.TupleType;
import io.axual.ksml.data.util.ConvertUtil;
import io.axual.ksml.data.util.HiddenKeys;
import io.axual.ksml.data.util.MapUtil;
import io.axual.ksml.data.util.NumericRangeChecker;
import io.axual.ksml.data.value.Struct;
import io.axual.ksml.data.value.Tuple;
import lombok.extern.slf4j.Slf4j;

import javax.annotation.Nullable;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Bidirectional mapper between KSML {@link io.axual.ksml.data.object.DataObject} values and
 * native Java representations (primitives and their wrappers, String, byte[], List, Map, and Tuple).
 *
 * <p>Responsibilities:</p>
 * <ul>
 *   <li>Convert native Java values to {@code DataObject} instances, optionally guided by an expected {@link io.axual.ksml.data.type.DataType}.</li>
 *   <li>Infer {@link io.axual.ksml.data.type.DataType} information from native values (lists, maps, tuples, primitives).</li>
 *   <li>Convert {@code DataObject} instances back to native Java forms.</li>
 *   <li>Resolve schemas via an optional {@link io.axual.ksml.data.notation.SchemaResolver} when field types reference schema names.</li>
 * </ul>
 *
 * <p>For complex types, conversion and inference are performed recursively. When an expected
 * {@code DataType} is provided but the produced value is not directly assignable, a compatibility
 * conversion is attempted via {@link io.axual.ksml.data.util.ConvertUtil}.</p>
 */
@Slf4j
public class NativeDataObjectMapper implements DataObjectMapper<Object> {
    private static final DataTypeDataSchemaMapper DATA_TYPE_DATA_SCHEMA_MAPPER = new DataTypeDataSchemaMapper();
    private final ConvertUtil converter;

    /**
     * Constructor for a new mapper.
     */
    public NativeDataObjectMapper() {
        this.converter = new ConvertUtil(this, DATA_TYPE_DATA_SCHEMA_MAPPER);
    }

    /**
     * Converts a native Java value to a DataObject, attempting to coerce it to the expected DataType when provided.
     *
     * @param expected the expected DataType, or null if unknown
     * @param value    the native value to convert
     * @return the DataObject representation of the value
     */
    public DataObject toDataObject(DataType expected, Object value) {
        if (value instanceof CharSequence val) value = val.toString();
        var result = convertObjectToDataObject(expected, value);
        if (expected != null && expected.isAssignableFrom(result).isNotAssignable())
            result = converter.convert(null, null, expected, result, false);
        return result;
    }

    /**
     * Internal conversion from a native Java value to a {@link DataObject} without post-conversion compatibility checks.
     *
     * <p>Handles primitives, wrappers, Strings, byte arrays, Lists, Maps, and Tuples. For collections,
     * this method delegates to specialized helpers that may use the provided expected type to guide
     * element conversion.</p>
     *
     * @param expected optional expected {@link DataType} used to steer coercion of numeric widths and collections
     * @param value    native Java value to convert
     * @return the corresponding {@code DataObject}
     * @throws io.axual.ksml.data.exception.DataException if the value type cannot be represented
     */
    private DataObject convertObjectToDataObject(DataType expected, Object value) {
        return switch (value) {
            case null -> ConvertUtil.convertNullToDataObject(expected);
            case DataObject val -> val;
            case
                Boolean val when (expected == null || expected == DataType.UNKNOWN || expected == DataBoolean.DATATYPE) ->
                new DataBoolean(val);
            case Byte val -> convertByteToDataObject(val, expected);
            case Short val -> convertShortToDataObject(val, expected);
            case Integer val -> convertIntegerToDataObject(val, expected);
            case Long val -> convertLongToDataObject(val, expected);
            case BigInteger val -> convertBigIntegerToDataObject(val, expected);
            case Double val -> convertDoubleToDataObject(val, expected);
            case Float val -> convertFloatToDataObject(val, expected);
            case byte[] val -> convertByteArrayToDataObject(val, expected);
            case CharSequence val -> new DataString(val.toString());
            // Use the expected element types when they match, so for example None becomes a typed null
            case Tuple<?> val when expected instanceof TupleType expectedTuple
                    && expectedTuple.subTypeCount() == val.elements().size() ->
                convertTupleToDataTuple(val, expectedTuple);
            case Tuple<?> val -> convertTupleToDataTuple(val);
            case List<?> val -> convertListToDataObject(val, expected);
            case Map<?, ?> val -> convertMapToDataObject(val, expected);
            default ->
                throw new DataException("Can not convert value to DataObject: " + value.getClass().getSimpleName());
        };
    }

    private DataObject convertByteToDataObject(Byte val, DataType expected) {
        if (expected == null || expected == DataType.UNKNOWN || expected == DataByte.DATATYPE)
            return new DataByte(val);
        if (expected == DataShort.DATATYPE) return new DataShort(val.shortValue());
        if (expected == DataInteger.DATATYPE) return new DataInteger(val.intValue());
        if (expected == DataLong.DATATYPE) return new DataLong(val.longValue());
        if (expected == DataFloat.DATATYPE) return new DataFloat(val.floatValue());
        if (expected == DataDouble.DATATYPE) return new DataDouble(val.doubleValue());
        return new DataByte(val);
    }

    private DataObject convertShortToDataObject(Short val, DataType expected) {
        if (expected == DataByte.DATATYPE) return new DataByte(NumericRangeChecker.convertLongToByte(val.longValue()));
        if (expected == null || expected == DataType.UNKNOWN || expected == DataShort.DATATYPE)
            return new DataShort(val);
        if (expected == DataInteger.DATATYPE) return new DataInteger(val.intValue());
        if (expected == DataLong.DATATYPE) return new DataLong(val.longValue());
        if (expected == DataFloat.DATATYPE) return new DataFloat(val.floatValue());
        if (expected == DataDouble.DATATYPE) return new DataDouble(val.doubleValue());
        return new DataShort(val);
    }

    private DataObject convertIntegerToDataObject(Integer val, DataType expected) {
        if (expected == DataByte.DATATYPE) return new DataByte(NumericRangeChecker.convertLongToByte(val.longValue()));
        if (expected == DataShort.DATATYPE) return new DataShort(NumericRangeChecker.convertLongToShort(val.longValue()));
        if (expected == null || expected == DataType.UNKNOWN || expected == DataInteger.DATATYPE)
            return new DataInteger(val);
        if (expected == DataLong.DATATYPE) return new DataLong(val.longValue());
        if (expected == DataFloat.DATATYPE) return new DataFloat(val.floatValue());
        if (expected == DataDouble.DATATYPE) return new DataDouble(val.doubleValue());
        return new DataInteger(val);
    }

    private DataObject convertLongToDataObject(Long val, DataType expected) {
        if (expected == DataByte.DATATYPE) return new DataByte(NumericRangeChecker.convertLongToByte(val));
        if (expected == DataShort.DATATYPE) return new DataShort(NumericRangeChecker.convertLongToShort(val));
        if (expected == DataInteger.DATATYPE) return new DataInteger(NumericRangeChecker.convertLongToInt(val));
        if (expected == null || expected == DataType.UNKNOWN || expected == DataLong.DATATYPE)
            return new DataLong(val);
        if (expected == DataFloat.DATATYPE) return new DataFloat(val.floatValue());
        if (expected == DataDouble.DATATYPE) return new DataDouble(val.doubleValue());
        return new DataLong(val);
    }

    // A number above 2^63 - 1, such as a uint64 value from Python or JSON
    private DataObject convertBigIntegerToDataObject(BigInteger val, DataType expected) {
        if (expected == DataDouble.DATATYPE) return new DataDouble(val.doubleValue());
        if (expected == DataFloat.DATATYPE) return new DataFloat(val.floatValue());
        return DataUInt64.of(val);
    }

    private DataObject convertDoubleToDataObject(Double val, DataType expected) {
        if (expected == DataByte.DATATYPE) return new DataByte(NumericRangeChecker.convertDoubleToByte(val));
        if (expected == DataShort.DATATYPE) return new DataShort(NumericRangeChecker.convertDoubleToShort(val));
        if (expected == DataInteger.DATATYPE) return new DataInteger(NumericRangeChecker.convertDoubleToInt(val));
        if (expected == DataLong.DATATYPE) return new DataLong(NumericRangeChecker.convertDoubleToLong(val));
        if (expected == null || expected == DataType.UNKNOWN || expected == DataDouble.DATATYPE)
            return new DataDouble(val);
        if (expected == DataFloat.DATATYPE) return new DataFloat(NumericRangeChecker.convertDoubleToFloat(val));
        return new DataDouble(val);
    }

    private DataObject convertFloatToDataObject(Float val, DataType expected) {
        if (expected == DataByte.DATATYPE) return new DataByte(NumericRangeChecker.convertDoubleToByte(val.doubleValue()));
        if (expected == DataShort.DATATYPE) return new DataShort(NumericRangeChecker.convertDoubleToShort(val.doubleValue()));
        if (expected == DataInteger.DATATYPE) return new DataInteger(NumericRangeChecker.convertDoubleToInt(val.doubleValue()));
        if (expected == DataLong.DATATYPE) return new DataLong(NumericRangeChecker.convertDoubleToLong(val.doubleValue()));
        if (expected == DataDouble.DATATYPE) return new DataDouble(val.doubleValue());
        if (expected == null || expected == DataType.UNKNOWN || expected == DataFloat.DATATYPE)
            return new DataFloat(val);
        return new DataFloat(val);
    }

    private DataObject convertByteArrayToDataObject(byte[] val, DataType expected) {
        if (expected instanceof ListType expectedListType)
            return convertByteArrayToList(val, expectedListType.valueType());
        if (expected == null || expected == DataType.UNKNOWN || expected == DataBytes.DATATYPE)
            return new DataBytes(val);
        return new DataBytes(val);
    }

    private DataObject convertListToDataObject(List<?> val, DataType expected) {
        if (expected == DataBytes.DATATYPE) return convertListToDataBytes(val);
        if (expected instanceof TupleType expectedTupleType) return convertListToDataTuple(val, expectedTupleType);
        return convertListToDataList(val, expected instanceof ListType expectedList ? expectedList.valueType() : DataType.UNKNOWN);
    }

    private DataObject convertMapToDataObject(Map<?, ?> val, DataType expected) {
        if (expected instanceof MapType expectedMapType) {
            return convertMapToDataMap(MapUtil.stringKeys(val), expectedMapType);
        }
        if (expected instanceof StructType expectedStruct) {
            return convertMapToDataStruct(MapUtil.stringKeys(val), expectedStruct.schema());
        } else {
            log.debug("Ignoring expected type {} for conversion", expected);
            return convertMapToDataStruct(MapUtil.stringKeys(val), (DataSchema) null);
        }
    }

    /**
     * Infer a {@link DataType} from a native Java value.
     *
     * <p>Numbers are mapped to their corresponding primitive types, collections and tuples are
     * delegated to dedicated inference helpers, and unknown values result in {@link DataType#UNKNOWN}.</p>
     *
     * @param value native Java value to inspect
     * @return the inferred {@code DataType}
     */
    private DataType inferDataTypeFromObject(Object value) {
        return switch (value) {
            case null -> DataNull.DATATYPE;
            case Boolean _ -> DataBoolean.DATATYPE;
            case Byte _ -> DataByte.DATATYPE;
            case Short _ -> DataShort.DATATYPE;
            case Integer _ -> DataInteger.DATATYPE;
            case Long _, BigInteger _ -> DataLong.DATATYPE;
            case Double _ -> DataDouble.DATATYPE;
            case Float _ -> DataFloat.DATATYPE;
            case byte[] _ -> DataBytes.DATATYPE;
            case String _ -> DataString.DATATYPE;
            case List<?> val -> inferListTypeFromList(val);
            case Map<?, ?> val -> inferDataTypeFromNativeMap(val, null);
            case Tuple<?> val -> inferTupleTypeFromTuple(val);
            default -> DataType.UNKNOWN;
        };
    }

    /**
     * Infer a {@link ListType} from a native list by inspecting the first element.
     *
     * <p>If the list is empty, the value type is {@link DataType#UNKNOWN}. The method assumes
     * homogeneous element types; validation elsewhere may reject heterogeneous lists.</p>
     *
     * @param list the source list
     * @return the inferred list type
     */
    private ListType inferListTypeFromList(List<?> list) {
        if (list.isEmpty()) return new ListType(DataType.UNKNOWN);
        return new ListType(inferDataTypeFromObject(list.getFirst()));
    }

    /**
     * Infer a {@link DataType} from a native Map, optionally guided by an expected {@link DataSchema}.
     *
     * <p>By default, a provided {@link StructSchema} leads to a {@link StructType} of that schema; otherwise
     * this implementation returns a schemaless {@link StructType}. Subclasses may override to produce
     * a {@link MapType} instead or to apply notation-specific rules.</p>
     *
     * @param map      the source map (keys are converted to String elsewhere when needed)
     * @param expected an expected schema, possibly null
     * @return the inferred {@code DataType}
     */
    protected DataType inferDataTypeFromNativeMap(Map<?, ?> map, DataSchema expected) {
        if (expected instanceof MapSchema mapSchema)
            return new MapType(DATA_TYPE_DATA_SCHEMA_MAPPER.fromDataSchema(mapSchema.valueSchema()));
        if (expected instanceof StructSchema structSchema) return new StructType(structSchema);
        return new StructType();
    }

    /**
     * Infer a {@link TupleType} from a native {@link Tuple} by inferring all element subtypes.
     *
     * @param list the source list
     * @return the inferred tuple type
     */
    private TupleType inferTupleTypeFromList(List<?> list) {
        final var subTypes = new DataType[list.size()];
        for (int index = 0; index < list.size(); index++) {
            subTypes[index] = inferDataTypeFromObject(list.get(index));
        }
        return new TupleType(subTypes);
    }

    /**
     * Infer a {@link TupleType} from a native {@link Tuple} by inferring all element subtypes.
     *
     * @param tuple the source tuple
     * @return the inferred tuple type
     */
    private TupleType inferTupleTypeFromTuple(Tuple<?> tuple) {
        final var subTypes = new DataType[tuple.elements().size()];
        for (int index = 0; index < tuple.elements().size(); index++) {
            subTypes[index] = inferDataTypeFromObject(tuple.elements().get(index));
        }
        return new TupleType(subTypes);
    }

    protected DataList convertByteArrayToList(byte[] bytes, DataType valueType) {
        final var result = new DataList(valueType);
        for (byte aByte : bytes) {
            result.add(new DataByte(aByte));
        }
        return result;
    }

    protected DataBytes convertListToDataBytes(List<?> list) {
        final var result = new byte[list.size()];
        for (var index = 0; index < list.size(); index++)
            result[index] = convertToByte(list.get(index));
        return new DataBytes(result);
    }

    // Accepts unsigned-byte range [-128, 255]: Python/JSON byte-array sources write 255 for 0xFF,
    // which must round-trip to (byte) -1. Out-of-range values (e.g. 300) are rejected loudly.
    protected byte convertToByte(Object object) {
        if (object instanceof Byte value) return value;
        if (object instanceof Short value) return checkUnsignedByte(value.longValue());
        if (object instanceof Integer value) return checkUnsignedByte(value.longValue());
        if (object instanceof Long value) return checkUnsignedByte(value);
        throw new DataException("Can not convert value to byte: " + object.getClass().getSimpleName());
    }

    private byte checkUnsignedByte(long value) {
        if (value < Byte.MIN_VALUE || value > NumericRangeChecker.UNSIGNED_BYTE_MAX_VALUE) {
            throw new DataException(
                    "Value %d does not fit in a byte (allowed range: %d..%d)"
                            .formatted(value, (int) Byte.MIN_VALUE, NumericRangeChecker.UNSIGNED_BYTE_MAX_VALUE));
        }
        return (byte) value;
    }

    protected DataTuple convertTupleToDataTuple(Tuple<?> tuple, TupleType expected) {
        if (tuple == null) return null;
        if (expected == null) expected = inferTupleTypeFromTuple(tuple);
        final var elements = new DataObject[tuple.elements().size()];
        for (var index = 0; index < tuple.elements().size(); index++)
            elements[index] = toDataObject(expected.subType(index), tuple.elements().get(index));
        return new DataTuple(elements);
    }

    protected DataTuple convertListToDataTuple(List<?> list, TupleType expected) {
        if (list == null) return null;
        if (expected == null) expected = inferTupleTypeFromList(list);
        final var elements = new DataObject[list.size()];
        for (var index = 0; index < list.size(); index++)
            elements[index] = toDataObject(expected.subType(index), list.get(index));
        return new DataTuple(elements);
    }

    /**
     * Convert a native {@link List} to a {@link DataList}, converting each element to the provided value type.
     *
     * <p>If an element is not directly assignable to the target value type, a compatibility conversion is attempted
     * via {@link ConvertUtil}.</p>
     *
     * @param list      the source list
     * @param valueType the desired element type for the resulting {@code DataList}
     * @return a {@code DataList} containing converted elements
     */
    protected DataList convertListToDataList(List<?> list, DataType valueType) {
        final var result = new DataList(valueType);
        list.forEach(element -> {
            var dataObject = toDataObject(valueType, element);
            if (valueType.isAssignableFrom(dataObject).isNotAssignable())
                dataObject = converter.convert(null, null, valueType, dataObject, false);
            result.add(toDataObject(valueType, dataObject));
        });
        return result;
    }

    /**
     * Convert a native {@link Map} with String keys to a {@link DataMap} with the given value type.
     *
     * @param map        source map with String keys
     * @param targetType the {@link MapType} describing the desired value type
     * @return a {@link DataMap} containing converted values
     */
    protected DataObject convertMapToDataMap(Map<String, Object> map, MapType targetType) {
        final var result = new DataMap(targetType.valueType());
        map.forEach((key, value) -> result.put(key, toDataObject(targetType.valueType(), value)));
        return result;
    }

    /**
     * Convert a native map to either a {@link DataMap} or a {@link DataStruct}, based on inferred type.
     *
     * <p>The inference is performed by {@link #inferDataTypeFromNativeMap(Map, DataSchema)} using the provided schema
     * hint. When a {@link MapType} is inferred, a {@code DataMap} is produced; when a {@link StructType} is inferred,
     * a {@code DataStruct} is produced.</p>
     *
     * @param map    map with String keys and native values
     * @param schema optional schema hint used for type inference
     * @return a {@link DataObject} representing the converted map
     */
    protected DataObject convertMapToDataStruct(Map<String, Object> map, DataSchema schema) {
        final var type = inferDataTypeFromNativeMap(map, schema);
        if (type instanceof MapType mapType) return convertMapToDataMap(map, mapType);
        if (type instanceof StructType structType) return convertMapToDataStruct(map, structType);
        throw new DataException("Can not convert map to DataObject: " + type.getClass().getSimpleName());
    }

    /**
     * Convert a native map to a {@link DataStruct} using the provided {@link StructType} for field typing.
     *
     * <p>When the struct has a schema, each field's schema is used to determine the target {@link DataType}
     * for the field value. Absent a schema, values are converted using inference.</p>
     *
     * @param map  map with String keys and native values
     * @param type the struct type (with or without schema) to apply
     * @return a {@link DataStruct} containing converted fields
     */
    protected DataObject convertMapToDataStruct(Map<String, Object> map, StructType type) {
        final var result = new DataStruct(type.schema());
        final var own = HiddenKeys.ownId(map.get(HiddenKeys.DESCRIPTOR)) != null;
        if (type.schema() != null && !type.schema().convertsFieldValues()) {
            map.forEach((key, value) -> {
                final var typed = HiddenKeys.typed(key, value, own);
                result.put(key, typed != null ? typed : toDataObject(null, value));
            });
            return result;
        }
        map.forEach((key, value) -> {
            final var typed = HiddenKeys.typed(key, value, own);
            if (typed != null) {
                result.put(key, typed);
                return;
            }
            final var field = type.schema() != null ? type.schema().field(key) : null;
            final var fieldSchema = field != null ? field.schema() : null;
            final var fieldType = DATA_TYPE_DATA_SCHEMA_MAPPER.fromDataSchema(fieldSchema);
            result.put(key, toDataObject(fieldType, value));
        });
        return result;
    }

    /**
     * Convert a native {@link Tuple} to a {@link DataTuple}, converting each element recursively.
     *
     * @param tuple source tuple with native elements
     * @return a {@code DataTuple} with converted elements
     */
    protected DataTuple convertTupleToDataTuple(Tuple<?> tuple) {
        final var elements = new DataObject[tuple.elements().size()];
        for (var index = 0; index < tuple.elements().size(); index++) {
            elements[index] = toDataObject(tuple.elements().get(index));
        }
        return new DataTuple(elements);
    }

    /**
     * Converts a DataObject back to its native Java representation (Object, Map, List, primitives, etc.).
     *
     * @param value the DataObject to convert
     * @return the native Java value
     */
    @Override
    public Object fromDataObject(DataObject value) {
        return switch (value) {
            case DataNull val -> val.value();
            case DataBoolean val -> val.value();
            case DataByte val -> val.value();
            case DataShort val -> val.value();
            case DataInteger val -> val.value();
            case DataUInt64 val -> val.unsignedValue();
            case DataLong val -> val.value();
            case DataDouble val -> val.value();
            case DataFloat val -> val.value();
            case DataBytes val -> val.value();
            case DataString val -> val.value();
            case DataEnum val -> val.value();
            case DataList val -> convertDataListToList(val);
            case DataMap val -> convertDataMapToMap(val);
            case DataStruct val -> convertDataStructToMap(val);
            case DataTuple val -> convertDataTupleToTuple(val);
            case null, default -> throw new DataException("Can not convert DataObject to native dataType: " + (value != null ? value.getClass().getSimpleName() : "null"));
        };
    }

    /**
     * Converts a DataList to a native Java List.
     *
     * @param list the DataList to convert
     * @return a List of native values, or null if the DataList represents null
     */
    @Nullable
    public List<Object> convertDataListToList(DataList list) {
        if (list.isNull()) return null;
        final var result = new ArrayList<>();
        list.forEach(element -> result.add(fromDataObject(element)));
        return result;
    }

    /**
     * Converts a DataMap to a native Java Map with String keys.
     *
     * @param map the DataMap to convert
     * @return a Map of native values, or null if the DataMap represents null
     */
    @Nullable
    public Map<String, Object> convertDataMapToMap(DataMap map) {
        if (map.isNull()) return null;
        return new Struct<>(map.contents(), this::fromDataObject);
    }

    /**
     * Converts a DataStruct to a native Java Map. For typed structs this preserves required fields
     * and includes only present optional fields; schemaless structs copy all entries.
     *
     * @param struct the DataStruct to convert
     * @return a Map of native values, or null if the DataStruct represents null
     */
    @Nullable
    public Map<String, Object> convertDataStructToMap(DataStruct struct) {
        if (struct.isNull()) return null;
        final var result = new Struct<>();
        if (struct.type().schema() instanceof StructSchema structSchema) {
            for (final var field : structSchema.fields()) {
                final var key = field.name();
                final var value = struct.get(key) != null ? fromDataObject(struct.get(key)) : null;
                if (field.required() || struct.containsKey(key))
                    result.put(key, value);
            }
            if (HiddenKeys.messageName(struct) != null) {
                for (final var key : List.of(HiddenKeys.DESCRIPTOR, HiddenKeys.UNKNOWN)) {
                    if (struct.containsKey(key)) result.put(key, fromDataObject(struct.get(key)));
                }
            }
        } else {
            struct.forEach((key, value) -> result.put(key, fromDataObject(value)));
        }

        return result;
    }

    /**
     * Converts a DataTuple to a native Tuple<Object>.
     *
     * @param value the DataTuple to convert
     * @return a Tuple containing native values
     */
    public Tuple<Object> convertDataTupleToTuple(DataTuple value) {
        final var elements = new Object[value.elements().size()];
        for (int index = 0; index < value.elements().size(); index++) {
            elements[index] = fromDataObject(value.elements().get(index));
        }

        return new Tuple<>(elements);
    }

}
