package io.axual.ksml.data.notation.protobuf.conformance;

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

import com.google.protobuf.DynamicMessage;
import io.axual.ksml.data.notation.NotationSettings;
import io.axual.ksml.data.notation.protobuf.conformance.ConformanceCase.Expect;
import io.axual.ksml.data.notation.protobuf.conformance.ConformanceCase.Output;

import java.util.List;
import java.util.Map;

import static io.axual.ksml.data.notation.protobuf.conformance.ConformanceCase.evolution;
import static io.axual.ksml.data.notation.protobuf.conformance.ConformanceCase.of;
import static io.axual.ksml.data.notation.protobuf.conformance.ConformanceFlavour.APICURIO;
import static io.axual.ksml.data.notation.protobuf.conformance.ConformanceFlavour.APICURIO_CONFLUENT_WIRE;
import static io.axual.ksml.data.notation.protobuf.conformance.ConformanceFlavour.CONFLUENT;

/**
 * The cases of the conformance suite. The design behaviour comes from the Protobuf design (feature table, "What
 * Python sees", the schema-change table and the writer schema check); a gap holds what {@code main} does today.
 */
final class ConformanceCases {
    static final String SCHEMA_FROM_SUBJECT = "AXPD-12725";
    static final String REGISTERED_OPTIONS = "AXPD-13015";

    // The Apicurio deserializer builds its descriptor from the schema text without the presence of proto3 optional
    // fields, so it writes an optional field at 0 as not set. A fact of the Apicurio library, not of KSML.
    static final String APICURIO_OPTIONAL = "The Apicurio deserializer drops the presence of proto3 optional fields";

    private ConformanceCases() {
    }

    static List<ConformanceCase> features() {
        return List.of(
                of("scalars3", "scalars3", "Scalars3", """
                        {"d":1.5,"f":2.5,"i32":-3,"i64":"-4","u32":4000000000,"u64":"5","s32":-7,"s64":"-8","f32":9,"f64":"10","sf32":-11,"sf64":"-12","b":true,"s":"text","by":"AQID"}""")
                        .expect(Expect.works("{'b': True, 'by': b'\\x01\\x02\\x03', 'd': 1.5, 'f': 2.5, 'f32': 9, 'f64': 10, 'i32': -3, 'i64': -4, 's': 'text', 's32': -7, 's64': -8, 'sf32': -11, 'sf64': -12, 'u32': 4000000000, 'u64': 5}")),
                of("scalars3 edge values", "scalars3", "Scalars3", """
                        {"d":"NaN","f":"-Infinity","i32":-2147483648,"i64":"-9223372036854775808","u32":4294967295,"u64":"9223372036854775807","s32":2147483647,"s64":"9223372036854775807","f32":4294967295,"f64":"18446744073709551615","sf32":-2147483648,"sf64":"-9223372036854775808","b":true,"s":"\u00fc\u20ac\ud83d\ude00","by":"/w=="}""")
                        .expect(Expect.works("{'b': True, 'by': b'\\xff', 'd': nan, 'f': -inf, 'f32': 4294967295, 'f64': 18446744073709551615, 'i32': -2147483648, 'i64': -9223372036854775808, 's': '\u00fc\u20ac\ud83d\ude00', 's32': 2147483647, 's64': 9223372036854775807, 'sf32': -2147483648, 'sf64': -9223372036854775808, 'u32': 4294967295, 'u64': 9223372036854775807}")),
                of("scalars3 uint64 above 2^63", "scalars3", "Scalars3", """
                        {"u64":"18446744073709551615"}""")
                        .expect(Expect.works("{'b': False, 'by': b'', 'd': 0.0, 'f': 0.0, 'f32': 0, 'f64': 0, 'i32': 0, 'i64': 0, 's': '', 's32': 0, 's64': 0, 'sf32': 0, 'sf64': 0, 'u32': 0, 'u64': 18446744073709551615}")),
                of("scalars3 defaults", "scalars3", "Scalars3", "{}")
                        .expect(Expect.works("{'b': False, 'by': b'', 'd': 0.0, 'f': 0.0, 'f32': 0, 'f64': 0, 'i32': 0, 'i64': 0, 's': '', 's32': 0, 's64': 0, 'sf32': 0, 'sf64': 0, 'u32': 0, 'u64': 0}")),
                of("scalars2 proto2", "scalars2", "Scalars2", """
                        {"id":"a","ratio":0.5,"flag":false,"data":"AQI=","values":["-1","2"],"packed":[1,2,3]}""")
                        .expect(Expect.works("{'data': b'\\x01\\x02', 'flag': False, 'id': 'a', 'packed': [1, 2, 3], 'ratio': 0.5, 'values': [-1, 2]}")),
                of("scalars2 proto2 not set", "scalars2", "Scalars2", """
                        {"id":"a"}""")
                        .expect(Expect.works("{'id': 'a', 'packed': [], 'values': []}")),
                of("enums", "enums", "Enums", """
                        {"color":"GREEN","colors":["RED","BLUE"]}""")
                        .expect(Expect.works("{'color': 'GREEN', 'colors': ['RED', 'BLUE']}")),
                of("enums2 proto2", "enums2", "Enums2", """
                        {"shade":"DARK","shades":["LIGHT"]}""")
                        .expect(Expect.works("{'shade': 'DARK', 'shades': ['LIGHT']}")),
                of("maps", "maps", "Maps", """
                        {"counts":{"a":1},"items":{"7":{"name":"x"}},"tones":{"t":"COLD"},"flags":{"true":"AQ=="}}""")
                        .expect(Expect.works("{'counts': {'a': 1}, 'flags': {'true': b'\\x01'}, 'items': {'7': {'name': 'x'}}, 'tones': {'t': 'COLD'}}")),
                of("maps empty", "maps", "Maps", "{}")
                        .expect(Expect.works("{'counts': {}, 'flags': {}, 'items': {}, 'tones': {}}")),
                of("nested", "nested", "Nested", """
                        {"inner":{"name":"n","level":"HIGH"},"inners":[{"name":"m"}],"level":"LOW"}""")
                        .expect(Expect.works("{'inner': {'level': 'HIGH', 'name': 'n'}, 'inners': [{'level': 'LEVEL_UNSPECIFIED', 'name': 'm'}], 'level': 'LOW'}")),
                // Writing a nested message needs the Confluent wire format, which has a message index
                of("nested message as record type", "nested", "Nested.Inner", """
                        {"name":"n","level":"HIGH"}""")
                        .expect(APICURIO_CONFLUENT_WIRE, Expect.works("{'level': 'HIGH', 'name': 'n'}"))
                        .expect(APICURIO, Expect.startup("nested message"))
                        .expect(CONFLUENT, Expect.works("{'level': 'HIGH', 'name': 'n'}")),
                of("oneofs", "oneofs", "Oneofs", """
                        {"id":"o","phone":"123","number":"5"}""")
                        .expect(Expect.works("{'id': 'o', 'number': 5, 'phone': '123'}")),
                of("oneofs message member", "oneofs", "Oneofs", """
                        {"id":"o","address":{"city":"c"},"fraction":0.25}""")
                        .expect(Expect.works("{'address': {'city': 'c'}, 'fraction': 0.25, 'id': 'o'}")),
                of("oneofs not set", "oneofs", "Oneofs", """
                        {"id":"o"}""")
                        .expect(Expect.works("{'id': 'o'}")),
                of("proto3 optional set to zero", "optional3", "Optional3", """
                        {"count":0,"name":"","plain":0,"text":""}""")
                        .expect(CONFLUENT, Expect.works("{'count': 0, 'name': '', 'plain': 0, 'text': ''}"))
                        .expect(APICURIO, Expect.works("{'count': 0, 'name': '', 'plain': 0, 'text': ''}").withoutConsumer(APICURIO_OPTIONAL)),
                of("proto3 optional not set", "optional3", "Optional3", """
                        {"plain":5}""")
                        .expect(CONFLUENT, Expect.works("{'plain': 5, 'text': ''}"))
                        .expect(APICURIO, Expect.works("{'plain': 5, 'text': ''}").withoutConsumer(APICURIO_OPTIONAL)),
                of("imports and well-known types", "imports", "Order", """
                        {"id":"o1","total":{"currency":"EUR","cents":"100"},"created":"2026-01-01T00:00:00Z","timeout":"3.500s","retries":"0","note":"hi","attributes":{"a":1,"b":[true,null]}}""")
                        .expect(Expect.works("{'attributes': {'a': 1.0, 'b': [True, None]}, 'created': {'nanos': 0, 'seconds': 1767225600}, 'id': 'o1', 'note': 'hi', 'retries': 0, 'timeout': {'nanos': 500000000, 'seconds': 3}, 'total': {'cents': 100, 'currency': 'EUR'}}")),
                of("well-known types not set", "imports", "Order", """
                        {"id":"o1"}""")
                        .expect(Expect.works("{'id': 'o1'}")),
                of("any", "any", "WithAny", """
                        {"id":"a","payload":{"@type":"type.googleapis.com/conformance.WithAny","id":"inner"}}""")
                        .expect(Expect.works("{'id': 'a', 'payload': {'type_url': 'type.googleapis.com/conformance.WithAny', 'value': b'\\n\\x05inner'}}")),
                of("recursion", "recursive", "Tree", """
                        {"name":"r","child":{"name":"c","child":{"name":"g"}},"children":[{"name":"x"}]}""")
                        .expect(Expect.works("{'child': {'child': {'children': [], 'name': 'g'}, 'children': [], 'name': 'c'}, 'children': [{'children': [], 'name': 'x'}], 'name': 'r'}")),
                of("reserved and options", "reserved", "Reserved", """
                        {"id":"r","cnt":3}""")
                        .expect(Expect.works("{'count': 3, 'id': 'r'}").withSchema("reserved \"old_name\"", "option deprecated = true", "\"key\""))
                        .gap(REGISTERED_OPTIONS, Expect.works("{'count': 3, 'id': 'r'}").withSchema("reserved \"old_name\"")),
                of("no package", "nopackage", "NoPackage", """
                        {"id":"n","part":{"number":1}}""")
                        .fullName("NoPackage")
                        .expect(Expect.works("{'id': 'n', 'part': {'number': 1}}")),
                of("several messages in one file", "several", "Several", """
                        {"id":"s","first":{"id":"f"},"third":{"number":3}}""")
                        .expect(Expect.works("{'first': {'id': 'f'}, 'id': 's', 'third': {'number': 3}}")),
                of("first message of a file as record type", "several", "First", """
                        {"id":"f"}""")
                        .expect(Expect.works("{'id': 'f'}")),
                of("last message of a file as record type", "several", "Third", """
                        {"number":3}""")
                        .expect(Expect.works("{'number': 3}")),
                of("services", "services", "Serviced", """
                        {"id":"x"}""")
                        .expect(Expect.works("{'id': 'x'}")),
                of("unused weak import", "weak", "Weak", """
                        {"id":"w"}""")
                        .expect(Expect.works("{'id': 'w'}")),
                of("type from a weak import", "weakused", "WeakUsed", """
                        {"id":"w","used":{"id":"u"}}""")
                        .expect(Expect.startup("conformance.used.Used")),
                of("extensions not set", "extensions", "Extendable", """
                        {"id":"e"}""")
                        .expect(Expect.works("{'id': 'e'}").withSchema("extend", "priority"))
                        .gap(APICURIO, REGISTERED_OPTIONS, Expect.works("{'id': 'e'}")),
                of("extension value", "extensions", "Extendable", null)
                        .input(descriptor -> DynamicMessage.newBuilder(descriptor)
                                .setField(descriptor.findFieldByName("id"), "e")
                                .setField(descriptor.getFile().findExtensionByName("priority"), 5)
                                .build())
                        .expect(Expect.works("{'@unknown': '<unknown>', 'id': 'e'}")),
                of("groups", "groups", "Grouped", """
                        {"id":"g","result":{"url":"u"}}""")
                        .expect(Expect.startup("'group' is not supported")),
                of("editions", "editions", "Edition", """
                        {"id":"e"}""")
                        .expect(Expect.startup("edition is not currently supported")),
                of("hidden keys", "nested", "Nested", """
                        {"inner":{"name":"n"}}""")
                        .python("str([sorted(k for k in d if k.startswith('@')) for d in (value, value['inner'])])")
                        .expect(Expect.works("[['@descriptor'], ['@descriptor']]")),
                of("oneof member written by its name", "oneofs", "Oneofs", """
                        {"id":"o"}""")
                        .output("{**value, 'phone': '555'}")
                        .expect(Expect.works("{'id': 'o'}").withOutput(Output.reader("""
                                {"id":"o","phone":"555"}"""))),
                of("two oneof members from Python", "oneofs", "Oneofs", """
                        {"id":"o"}""")
                        .output("{**value, 'phone': '555', 'email': 'e'}")
                        .expect(Expect.fails("contact")),
                of("uint32 4000000000 from Python", "scalars3", "Scalars3", "{}")
                        .python("str(value['u32'])")
                        .output("{**value, 'u32': 4000000000}")
                        .expect(Expect.works("0").withOutput(Output.reader("""
                                {"u32":4000000000}"""))),
                of("uint64 above 2^63 from Python", "scalars3", "Scalars3", "{}")
                        .python("str(value['u64'])")
                        .output("{**value, 'u64': 18446744073709551615}")
                        .expect(Expect.works("0").withOutput(Output.reader("""
                                {"u64":"18446744073709551615"}"""))),
                of("negative uint64 from Python", "scalars3", "Scalars3", "{}")
                        .python("str(value['u64'])")
                        .output("{**value, 'u64': -1}")
                        .expect(Expect.fails("u64")),
                // A uint64 or fixed64 is a positive int in Python, in every shape, also above 2^63 - 1
                of("uint64 in every shape", "uint64", "Uint64s", """
                        {"u":"18446744073709551615","f":"9223372036854775808","list":["0","9223372036854775807","18446744073709551615"],"one":"18446744073709551615","values":{"a":"18446744073709551615"},"names":{"18446744073709551615":"max"},"wrapped":"18446744073709551615"}""")
                        .expect(Expect.works("{'f': 9223372036854775808, 'list': [0, 9223372036854775807, 18446744073709551615], 'names': {'18446744073709551615': 'max'}, 'one': 18446744073709551615, 'u': 18446744073709551615, 'values': {'a': 18446744073709551615}, 'wrapped': 18446744073709551615}")),
                of("uint64 in every shape from Python", "uint64", "Uint64s", "{}")
                        .output("{'u': 2**64 - 1, 'f': 2**63, 'list': [0, 2**63 - 1, 2**64 - 1], 'one': 2**64 - 1, 'values': {'a': 2**64 - 1}, 'names': {str(2**64 - 1): 'max'}, 'wrapped': 2**64 - 1}")
                        .expect(Expect.works("{'f': 0, 'list': [], 'names': {}, 'u': 0, 'values': {}}").withOutput(Output.reader("""
                                {"u":"18446744073709551615","f":"9223372036854775808","list":["0","9223372036854775807","18446744073709551615"],"one":"18446744073709551615","values":{"a":"18446744073709551615"},"names":{"18446744073709551615":"max"},"wrapped":"18446744073709551615"}"""))),
                of("negative uint64 in a list from Python", "uint64", "Uint64s", "{}")
                        .output("{**value, 'list': [1, -1]}")
                        .expect(Expect.fails("list")),
                of("negative fixed64 from Python", "uint64", "Uint64s", "{}")
                        .output("{**value, 'f': -1}")
                        .expect(Expect.fails("field 'f'")),
                of("negative UInt64Value from Python", "uint64", "Uint64s", "{}")
                        .output("{**value, 'wrapped': -1}")
                        .expect(Expect.fails("wrapped")),
                of("uint64 above 2^64 - 1 from Python", "uint64", "Uint64s", "{}")
                        .output("{**value, 'u': 2**64}")
                        .expect(Expect.fails("does not fit in a long or an unsigned 64-bit number")),
                of("key that is not a field", "scalars3", "Scalars3", "{}")
                        .python("str(value['i32'])")
                        .output("{**value, 'nope': 1}")
                        .expect(Expect.fails("nope")),
                of("key that is not a field with extraFields drop", "scalars3", "Scalars3", "{}")
                        .settings(Map.of(NotationSettings.EXTRA_FIELDS, "drop"))
                        .python("str(value['i32'])")
                        .output("{**value, 'nope': 1}")
                        .expect(Expect.works("0").withOutput(Output.reader("{}"))),
                of("all well-known types", "wellknown", "WellKnown", """
                        {"d":1.5,"f":0.5,"i64":"5","u64":"7","i32":0,"u32":3,"b":false,"s":"x","by":"AQ==","attrs":{"a":"t","n":[1,null]},"v":null,"list":[1,"a"],"at":"2026-01-01T00:00:00.5Z","took":"1.5s","mask":"a.b","nothing":{},"counts":["1","2"],"values":[null,true]}""")
                        .expect(Expect.works("{'at': {'nanos': 500000000, 'seconds': 1767225600}, 'attrs': {'a': 't', 'n': [1.0, None]}, 'b': False, 'by': b'\\x01', 'counts': [1, 2], 'd': 1.5, 'f': 0.5, 'i32': 0, 'i64': 5, 'list': [1.0, 'a'], 'mask': {'paths': ['a.b']}, 'nothing': {}, 's': 'x', 'took': {'nanos': 500000000, 'seconds': 1}, 'u32': 3, 'u64': 7, 'v': None, 'values': [None, True]}")),
                of("well-known types from Python", "wellknown", "WellKnown", "{}")
                        .output("{**value, 'i64': 0, 's': 'hi', 'b': False, 'attrs': {'n': 1, 'l': [None, 'x']}, 'v': None, 'list': [True], 'at': '2026-11-28T10:00:00.5Z', 'took': '-1.5s', 'values': [1, None]}")
                        .expect(Expect.works("{'counts': [], 'values': []}").withOutput(Output.reader("""
                                {"i64":"0","s":"hi","b":false,"attrs":{"n":1,"l":[null,"x"]},"v":null,"list":[true],"at":"2026-11-28T10:00:00.500Z","took":"-1.500s","values":[1,null]}"""))),
                of("wrapper from Python in the old dict form", "wellknown", "WellKnown", "{}")
                        .output("{**value, 'i64': {'value': 3}}")
                        .expect(Expect.works("{'counts': [], 'values': []}").withOutput(Output.reader("""
                                {"i64":"3"}"""))),
                of("integer above 2^53 in a Struct from Python", "wellknown", "WellKnown", "{}")
                        .output("{**value, 'attrs': {'n': 2**53 + 1}}")
                        .expect(Expect.fails("attrs[n]")),
                of("Timestamp from Python text that is not a time", "wellknown", "WellKnown", "{}")
                        .output("{**value, 'at': 'yesterday'}")
                        .expect(Expect.fails("field 'at'")),
                // One strict value rule: a value of the wrong type fails and names the field
                strict("int32 from a division", "{**value, 'i32': 7 / 2}", "field 'i32'"),
                strict("int32 from a float with no fraction", "{**value, 'i32': 3.0}", "field 'i32'"),
                strict("int32 from text", "{**value, 'i32': '5'}", "field 'i32'"),
                strict("int32 from a bool", "{**value, 'i32': True}", "field 'i32'"),
                strict("string from a number", "{**value, 's': 5}", "field 's'"),
                strict("string from a dict", "{**value, 's': {'a': 1}}", "field 's'"),
                strict("string from bytes", "{**value, 's': b'abc'}", "field 's'"),
                strict("bool from text", "{**value, 'b': 'true'}", "field 'b'"),
                strict("float out of range", "{**value, 'f': 1e40}", "field 'f'"),
                of("float that loses precision from Python", "scalars3", "Scalars3", "{}")
                        .python("str(value['f'])")
                        .output("{**value, 'f': 16777217}")
                        .expect(Expect.works("0.0").withOutput(Output.reader("""
                                {"f":16777216}"""))),
                of("None in a list of messages from Python", "nested", "Nested", "{}")
                        .python("str(value['inners'])")
                        .output("{**value, 'inners': [None]}")
                        .expect(Expect.fails("inners")),
                of("None in a list of numbers from Python", "scalars2", "Scalars2", """
                        {"id":"a"}""")
                        .python("str(value['values'])")
                        .output("{**value, 'values': [1, None]}")
                        .expect(Expect.fails("values")),
                of("unknown enum name from Python", "nested", "Nested", "{}")
                        .python("str(value['level'])")
                        .output("{**value, 'level': 'HIGHEST'}")
                        .expect(Expect.fails("level")),
                of("fields set to zero from Python", "optional3", "Optional3", """
                        {"plain":5}""")
                        .python("str(value['plain'])")
                        .output("{**value, 'count': 0, 'flag': False, 'plain': 0}")
                        .expect(CONFLUENT, Expect.works("5").withOutput(Output.reader("""
                                {"count":0,"flag":false}""")))
                        .expect(APICURIO, Expect.works("5").withOutput(Output.reader("""
                                {"count":0,"flag":false}""")).withoutConsumer(APICURIO_OPTIONAL)),
                of("None for optional fields from Python", "optional3", "Optional3", """
                        {"plain":5,"count":1}""")
                        .python("str(value['plain'])")
                        .output("{**value, 'count': None, 'name': None}")
                        .expect(CONFLUENT, Expect.works("5").withOutput(Output.reader("""
                                {"plain":5}""")))
                        .expect(APICURIO, Expect.works("5").withOutput(Output.reader("""
                                {"plain":5}""")).withoutConsumer(APICURIO_OPTIONAL)),
                of("oneof members of the same type from Python", "oneofs", "SameType", "{}")
                        .python("str(sorted(k for k in value if not k.startswith('@')))")
                        .output("{**value, 'work': {'city': 'c'}, 'second': 's'}")
                        .expect(Expect.works("[]").withOutput(Output.reader("""
                                {"work":{"city":"c"},"second":"s"}"""))),
                of("two oneof members of the same type from Python", "oneofs", "SameType", "{}")
                        .output("{**value, 'home': {'city': 'h'}, 'work': {'city': 'w'}}")
                        .expect(Expect.fails("target"))
        );
    }

    /** A Python function returns a value of the wrong type for a Scalars3 field. */
    private static ConformanceCase strict(String name, String output, String field) {
        return of(name + " from Python", "scalars3", "Scalars3", "{}")
                .output(output)
                .expect(Expect.fails(field));
    }

    static List<ConformanceCase> schemaChanges() {
        return List.of(
                // The rows of the table "What a producer's schema change does"
                evolution("added-field", """
                        {"id":"1","name":"n","channel":"web"}""")
                        .expect(Expect.works("{'@unknown': '<unknown>', 'id': '1', 'name': 'n'}")),
                evolution("enum-added-proto3", """
                        {"id":"1","color":"BLUE"}""")
                        .expect(Expect.works("{'color': 2, 'id': '1'}")),
                // proto2 enums are closed: a new value goes to the unknown fields, a map entry whole, and the new values
                // of a repeated field move to the end
                evolution("enum-added-proto2", """
                        {"id":"1","shade":"BLUE","shades":["LIGHT","BLUE","DARK"],"byName":{"a":"WARM","b":"COLD"}}""")
                        .expect(Expect.works("{'@unknown': '<unknown>', 'by_name': {'b': 'COLD'}, 'id': '1', 'shades': ['LIGHT', 'DARK']}")
                                .withOutput(Output.writer("""
                                        {"id":"1","shade":"BLUE","shades":["LIGHT","DARK","BLUE"],"byName":{"a":"WARM","b":"COLD"}}"""))),
                evolution("enum-added-proto2-required", """
                        {"id":"1","shade":"BLUE"}""")
                        .expect(Expect.fails("shade")),
                evolution("renamed-field", """
                        {"id":"1","title":"t"}""")
                        .expect(Expect.works("{'id': '1', 'name': 't'}")),
                evolution("removed-field", """
                        {"id":"1"}""")
                        .expect(Expect.works("{'id': '1', 'name': ''}")),
                evolution("number-changed", """
                        {"id":"1","qty":7}""")
                        .expect(Expect.fails("qty")),
                evolution("number-changed with writerSchemaCheck warn", "number-changed", """
                        {"id":"1","qty":7}""")
                        .settings(Map.of(NotationSettings.WRITER_SCHEMA_CHECK, "warn"))
                        .expect(Expect.works("{'@unknown': '<unknown>', 'id': '1', 'qty': 0}")),
                evolution("numbers-swapped", """
                        {"id":"1","a":1,"b":2}""")
                        .expect(Expect.fails("conformance.Event")),
                evolution("int32-to-int64-local-int32", """
                        {"id":"1","count":"5"}""")
                        .expect(Expect.fails("conformance.Event")),
                evolution("int32-to-int64-local-int64-old", """
                        {"id":"1","count":-5}""")
                        .expect(Expect.works("{'count': -5, 'id': '1'}")),
                evolution("int32-to-int64-local-int64-new", """
                        {"id":"1","count":"-5"}""")
                        .expect(Expect.works("{'count': -5, 'id': '1'}")),
                // The scenarios s01 to s19 of ProtobufSchemaEvolutionCompatibilityTest, as a producer and KSML
                evolution("s01-add-optional-field", """
                        {"name":"n","timestamp":"100","value":"v"}""")
                        .expect(Expect.works("{'location': '', 'name': 'n', 'timestamp': 100, 'value': 'v'}")),
                evolution("s02-remove-optional-field", """
                        {"name":"n"}""")
                        .expect(Expect.works("{'color': '', 'name': 'n'}")),
                evolution("s03-add-required-field", """
                        {"name":"n","value":"v"}""")
                        .expect(Expect.fails("unit")),
                evolution("s04-remove-required-field", """
                        {"name":"n"}""")
                        .expect(Expect.fails("value")),
                evolution("s05-optional-to-required", """
                        {"name":"n","status":"on"}""")
                        .expect(Expect.works("{'name': 'n', 'status': 'on'}")),
                evolution("s05b-optional-to-required-old-data", "s05-optional-to-required", """
                        {"name":"n"}""")
                        .expect(Expect.fails("status")),
                evolution("s06-required-to-optional", """
                        {"name":"n","status":"on"}""")
                        .expect(Expect.works("{'name': 'n', 'status': 'on'}")),
                evolution("s07-int32-to-int64", """
                        {"count":-5}""")
                        .expect(Expect.works("{'count': -5}")),
                evolution("s08-int64-to-int32", """
                        {"count":"5"}""")
                        .expect(Expect.fails("conformance.Event")),
                evolution("s09-string-to-int32", """
                        {"count":"5"}""")
                        .expect(Expect.fails("conformance.Event")),
                evolution("s10-int32-to-string", """
                        {"count":5}""")
                        .expect(Expect.fails("conformance.Event")),
                evolution("s11-changed-default", """
                        {"name":"n"}""")
                        .expect(Expect.works("{'name': 'n'}")),
                evolution("s12-add-enum-value", """
                        {"name":"n","status":"INACTIVE"}""")
                        .expect(Expect.works("{'name': 'n', 'status': 'INACTIVE'}")),
                evolution("s13-remove-enum-value", """
                        {"name":"n","status":"PENDING"}""")
                        .expect(Expect.works("{'name': 'n', 'status': 2}")),
                evolution("s14-reorder-enum-values", """
                        {"name":"n","status":"INACTIVE"}""")
                        .expect(Expect.fails("conformance.Event")),
                evolution("s15-nested-add-field", """
                        {"id":"1","location":{"city":"c"}}""")
                        .expect(Expect.works("{'id': '1', 'location': {'city': 'c', 'country': ''}}")),
                evolution("s16-nested-type-change", """
                        {"id":"1","location":{"city":"c"}}""")
                        .expect(Expect.fails("city")),
                evolution("s17-reorder-fields", """
                        {"name":"n","timestamp":"100","value":"v"}""")
                        .expect(Expect.fails("conformance.Event")),
                evolution("s18-add-oneof-member", """
                        {"name":"n","count":3}""")
                        .expect(Expect.works("{'count': 3, 'name': 'n'}")),
                evolution("s19-remove-oneof-member", """
                        {"name":"n","ratio":0.5}""")
                        .expect(Expect.works("{'@unknown': '<unknown>', 'name': 'n'}"))
        );
    }
}
