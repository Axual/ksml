package io.axual.ksml.python;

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

import io.axual.ksml.data.exception.DataException;
import io.axual.ksml.data.object.DataByte;
import io.axual.ksml.data.object.DataBytes;
import io.axual.ksml.data.object.DataDouble;
import io.axual.ksml.data.object.DataFloat;
import io.axual.ksml.data.object.DataInteger;
import io.axual.ksml.data.object.DataLong;
import io.axual.ksml.data.object.DataShort;
import io.axual.ksml.data.object.DataUInt64;
import io.axual.ksml.data.type.DataType;
import io.axual.ksml.data.type.ListType;
import io.axual.ksml.data.type.TupleType;
import io.axual.ksml.data.util.NumericRangeChecker;
import io.axual.ksml.data.value.Tuple;
import io.axual.ksml.proxy.base.AbstractProxy;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Value;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public class PythonNativeMapper {
    // The type names of floating point numbers: a Python float, or a Java Double or Float
    private static final Set<String> FLOATING_POINT_TYPES = Set.of("float", "Double", "Float");
    // Shared by all mappers, so that PythonContext.close() can remove a closed context. The types refer to their
    // context, so a kept entry would keep the whole Python context in memory.
    private static final Map<Context, PythonTypes> TYPES_BY_CONTEXT = new ConcurrentHashMap<>();

    private static boolean isFloatingPoint(Value number) {
        final var type = number.getMetaObject();
        return type != null && FLOATING_POINT_TYPES.contains(type.getMetaSimpleName());
    }

    /**
     * Converts a scalar; returns null otherwise (null included, since None needs the context).
     */
    private static Value scalarToPythonValue(Object object) {
        return switch (object) {
            case Value value -> value;
            case null -> null;
            case Boolean value -> Value.asValue(value);
            case Byte value -> Value.asValue(value);
            case Short value -> Value.asValue(value);
            case Integer value -> Value.asValue(value);
            case Long value -> Value.asValue(value);
            case Float value -> Value.asValue(value);
            case Double value -> Value.asValue(value);
            case String value -> Value.asValue(value);
            default -> null;
        };
    }

    private static DataException unsupportedType(Object object) {
        return new DataException("Can not convert native value to Python dataType: " + object.getClass().getSimpleName());
    }

    private static Context currentContext() {
        try {
            return Context.getCurrent();
        } catch (IllegalStateException e) {
            throw new DataException("Converting a value to Python needs an entered Python context", e);
        }
    }

    /** Forgets the Python types of a context that is closed. */
    static void forget(Context context) {
        TYPES_BY_CONTEXT.remove(context);
    }

    public Object fromPython(Object object) {
        return fromPython(null, object);
    }

    public Object fromPython(DataType expected, Object object) {
        if (object instanceof Value value) {
            // If we got a polyglot Value object, then convert it below before letting the remainder be
            // handled by the superclass
            object = polyglotValueToNative(expected, value);
        }
        return object;
    }

    private Object polyglotValueToNative(DataType expected, Value object) {
        if (object.isNull()) return null;
        if (object.isBoolean()) return object.asBoolean();
        if (object.isNumber()) return polyglotNumberToNative(expected, object);
        if (object.isString()) return object.asString();
        // A Python bytes, bytearray or memoryview
        if (object.hasBufferElements()) return bufferToByteArray(object);
        if (object.hasArrayElements()) {
            final var result = polyglotArrayToNative(expected, object);
            if (result != null)
                return result;
        }
        // By default, try to decode a dict as a struct
        if (object.hasHashEntries()) return polyglotMapToNative(object);

        throw new DataException("Can not convert Python dataType to DataObject: "
                + object.getClass().getSimpleName()
                + (expected != null ? ", expected: " + expected : ""));
    }

    private Object polyglotNumberToNative(DataType expected, Value object) {
        // GraalVM's Value.asByte()/asShort()/asInt()/asLong()/asFloat()/asDouble() throw when the
        // Python value does not fit in the requested Java primitive (e.g. asByte() on Python int 300).
        // The library raises ClassCastException with a generic message ("Invalid or lossy primitive
        // coercion") that does not name the expected KSML type, and on some paths
        // UnsupportedOperationException is raised instead. Catch both and rethrow as DataException
        // so the producer sees a pointed, actionable error.
        try {
            if (expected != null) {
                final var result = polyglotExpectedNumberToNative(expected, object);
                if (result != null)
                    return result;
            }
            // Without a numeric expected type, a float becomes a double and an int a long, whatever its value.
            // asLong() rejects an int too large for a long, instead of losing precision as a double.
            // Not a ternary: that would turn the long into a double too
            if (isFloatingPoint(object)) return object.asDouble();
            return integerToNative(object);
        } catch (ClassCastException | UnsupportedOperationException e) {
            throw new DataException("Python value " + object + " does not fit in expected type "
                    + (expected != null ? expected : DataLong.DATATYPE), e);
        }
    }

    /**
     * Converts a Python number to the specific Java primitive wrapper {@code expected} names.
     *
     * @return the converted value, or {@code null} if {@code expected} names no known numeric type
     */
    private Object polyglotExpectedNumberToNative(DataType expected, Value object) {
        if (expected == DataByte.DATATYPE) return object.asByte();
        if (expected == DataShort.DATATYPE) return object.asShort();
        if (expected == DataInteger.DATATYPE) return object.asInt();
        if (expected == DataLong.DATATYPE) return object.asLong();
        // asFloat() rejects any double that a float can not hold exactly, such as 3.14
        if (expected == DataFloat.DATATYPE)
            return object.fitsInFloat() ? object.asFloat() : NumericRangeChecker.convertDoubleToFloat(object.asDouble());
        if (expected == DataDouble.DATATYPE) return object.asDouble();
        return null;
    }

    // A long, or a BigInteger for a uint64 value from 2^63 to 2^64 - 1
    private static Object integerToNative(Value object) {
        if (object.fitsInLong()) return object.asLong();
        if (object.fitsInBigInteger()) {
            final var value = object.asBigInteger();
            if (value.signum() > 0 && value.compareTo(DataUInt64.MAX_VALUE) <= 0) return value;
        }
        throw new DataException("Python value " + object + " does not fit in a long or an unsigned 64-bit number");
    }

    private Object polyglotArrayToNative(DataType expected, Value object) {
        if (expected == DataBytes.DATATYPE)
            return polyglotArrayToByteArray(object);
        if (expected instanceof TupleType expectedTuple)
            return polyglotArrayToTuple(expectedTuple, object);
        if (expected == null || expected == DataType.UNKNOWN || expected instanceof ListType)
            return polyglotArrayToList(expected, object);
        return null;
    }

    private static byte[] bufferToByteArray(Value object) {
        final var size = object.getBufferSize();
        if (size > Integer.MAX_VALUE) throw new DataException("Python bytes of " + size + " bytes are too large");
        final var bytes = new byte[(int) size];
        object.readBuffer(0, bytes, 0, bytes.length);
        return bytes;
    }

    /**
     * Converts a Python list of numbers from 0 to 255 to a Java {@code byte[]}.
     */
    private Object polyglotArrayToByteArray(Value object) {
        final var bytes = new byte[(int) object.getArraySize()];
        for (var index = 0; index < object.getArraySize(); index++) {
            final var item = object.getArrayElement(index);
            final var element = item.isNumber() && !item.isBoolean() && !isFloatingPoint(item) && item.fitsInInt() ? item.asInt() : -1;
            if (element < 0 || element > NumericRangeChecker.UNSIGNED_BYTE_MAX_VALUE) {
                throw new DataException("Python value " + item + " at index " + index
                        + " is not a byte: use bytes, a bytearray or a list of numbers from 0 to "
                        + NumericRangeChecker.UNSIGNED_BYTE_MAX_VALUE);
            }
            bytes[index] = (byte) element;
        }
        return bytes;
    }

    /**
     * Converts a Python array to a {@link Tuple}, converting each element to its expected sub-type.
     */
    private Object polyglotArrayToTuple(TupleType expectedTuple, Value object) {
        final var elements = new Object[(int) object.getArraySize()];
        for (var index = 0; index < object.getArraySize(); index++) {
            var subType = expectedTuple.subType(index);
            elements[index] = fromPython(subType, object.getArrayElement(index));
        }
        return new Tuple<>(elements);
    }

    /**
     * Converts a Python array to a Java {@link ArrayList}, converting each element to {@code expected}'s value type.
     */
    private Object polyglotArrayToList(DataType expected, Value object) {
        final var valueType = expected != null && expected != DataType.UNKNOWN ? ((ListType) expected).valueType() : DataType.UNKNOWN;
        final var result = new ArrayList<>();
        for (var index = 0; index < object.getArraySize(); index++) {
            result.add(fromPython(valueType, object.getArrayElement(index)));
        }
        return result;
    }

    private Map<String, Object> polyglotMapToNative(Value object) {
        final var result = new LinkedHashMap<String, Object>();
        final var entries = object.getHashEntriesIterator();
        while (entries.hasIteratorNextElement()) {
            final var entry = entries.getIteratorNextElement();
            final var key = entry.getArrayElement(0);
            result.put(key.isString() ? key.asString() : String.valueOf(nestedToNative(key)), nestedToNative(entry.getArrayElement(1)));
        }
        return result;
    }

    // A value inside a dict or list, whose type KSML core checks later. A number becomes the smallest of Integer and Long
    private Object nestedToNative(Value object) {
        if (object.isNull()) return null;
        if (object.isBoolean()) return object.asBoolean();
        if (object.isNumber()) {
            if (isFloatingPoint(object)) return object.asDouble();
            if (object.fitsInInt()) return object.asInt();
            return integerToNative(object);
        }
        if (object.isString()) return object.asString();
        if (object.hasBufferElements()) return bufferToByteArray(object);
        if (object.hasHashEntries()) return polyglotMapToNative(object);
        if (object.hasArrayElements()) {
            final var result = new ArrayList<>((int) object.getArraySize());
            for (var index = 0; index < object.getArraySize(); index++) result.add(nestedToNative(object.getArrayElement(index)));
            return result;
        }
        throw new DataException("Can not convert Python value of type " + typeName(object)
                + ": convert it to a dict, list, str, number, bool or bytes first, for example with vars(obj) for an object");
    }

    private static String typeName(Value object) {
        final var type = object.getMetaObject();
        return type != null ? type.getMetaSimpleName() : object.toString();
    }

    /**
     * Like {@link #toRealPythonValue(Context, Object)}, but looks the current context up lazily.
     */
    public Value toRealPythonValue(Object object) {
        if (object instanceof AbstractProxy proxy)
            return Value.asValue(proxy);
        final var scalar = scalarToPythonValue(object);
        if (scalar != null)
            return scalar;
        return toRealPythonValue(currentContext(), object);
    }

    /**
     * Builds a genuine Python dict/list/tuple/None, by filling in Python's own types. Never exposes a Java object to Python.
     */
    public Value toRealPythonValue(Context context, Object object) {
        if (object instanceof AbstractProxy proxy) return Value.asValue(proxy);
        final var scalar = scalarToPythonValue(object);
        if (scalar != null) return scalar;
        final var types = TYPES_BY_CONTEXT.computeIfAbsent(context, PythonTypes::of);
        if (object == null) return types.none();
        return switch (object) {
            case BigInteger value -> types.unsigned64(value.longValue());
            case byte[] value -> types.bytes(value);
            case List<?> value -> {
                final var pyList = types.list().execute();
                for (var element : value)
                    pyList.invokeMember("append", toRealPythonValue(context, element));
                yield pyList;
            }
            case Tuple<?> value -> {
                final var pyList = types.list().execute();
                for (var element : value.elements())
                    pyList.invokeMember("append", toRealPythonValue(context, element));
                yield types.tuple().execute(pyList);
            }
            case Map<?, ?> value -> {
                final var pyDict = types.dict().execute();
                // KSML map keys are always strings; force it
                value.forEach((k, v) -> pyDict.putHashEntry(String.valueOf(k), toRealPythonValue(context, v)));
                yield pyDict;
            }
            default ->
                    throw unsupportedType(object);
        };
    }

    /**
     * @param context the Python context
     * @param value   the bytes
     * @return a Python {@code bytes} object
     */
    public Value toPythonBytes(Context context, byte[] value) {
        return TYPES_BY_CONTEXT.computeIfAbsent(context, PythonTypes::of).bytes(value);
    }

    private record PythonTypes(Value dict, Value list, Value tuple, Value latin1Encode, Value unsigned64, Value none) {
        static PythonTypes of(Context context) {
            return new PythonTypes(
                    context.eval(PythonContext.PYTHON, "dict"),
                    context.eval(PythonContext.PYTHON, "list"),
                    context.eval(PythonContext.PYTHON, "tuple"),
                    context.eval(PythonContext.PYTHON, "lambda text: text.encode('latin-1')"),
                    context.eval(PythonContext.PYTHON, "lambda bits: bits & 0xFFFFFFFFFFFFFFFF"),
                    context.eval(PythonContext.PYTHON, "type(None)").execute());
        }

        // A Python int from 0 to 2^64 - 1, made from the signed bits of a uint64
        Value unsigned64(long bits) {
            return unsigned64.execute(bits);
        }

        // Latin-1 maps each char to one byte, so this builds the Python bytes in one step, also for large values
        Value bytes(byte[] value) {
            return latin1Encode.execute(new String(value, StandardCharsets.ISO_8859_1));
        }
    }
}
