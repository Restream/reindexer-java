/*
 * Copyright 2020-present Restream
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package ru.rt.restream.reindexer.expression;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import ru.rt.restream.reindexer.TimeUnit;
import ru.rt.restream.reindexer.binding.cproto.ByteBuffer;

import java.nio.charset.StandardCharsets;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

@Tag("builtin")
@Tag("cproto")
public class ArithmeticExpressionSerializationTest {

    @Test
    public void testArithmeticWireFormat() {
        ByteBuffer buffer = new ByteBuffer();
        Expression.arithmetic("id + 1").serializeWhere(buffer);
        assertArrayEquals(new byte[]{4, 6, 'i', 'd', ' ', '+', ' ', '1'}, buffer.bytes());
    }

    @Test
    public void testLongUtf8Expression() {
        String expression = String.join(" + ", Collections.nCopies(30, "цена"));
        ByteBuffer buffer = new ByteBuffer();
        Expression.arithmetic(expression).serializeWhere(buffer);
        ByteBuffer reader = new ByteBuffer(buffer.bytes()).rewind();
        assertEquals(4, reader.getVarUInt());
        assertEquals(expression.getBytes(StandardCharsets.UTF_8).length, reader.getVarUInt());
        assertArrayEquals(expression.getBytes(StandardCharsets.UTF_8), reader.getBytes());
        assertEquals(expression, Expression.arithmetic(expression).toString());
    }

    @Test
    public void testNullExpression() {
        assertThrows(NullPointerException.class, () -> Expression.arithmetic(null));
    }

    @Test
    public void testFieldNameQuoting() {
        assertEquals("flat_array_len(id)", Expression.flatArrayLength("id").arithmeticText());
        assertEquals("flat_array_len(nested.field)", Expression.flatArrayLength("nested.field").arithmeticText());
        assertEquals("flat_array_len(arr[*])", Expression.flatArrayLength("arr[*]").arithmeticText());
        assertEquals("flat_array_len(arr[0])", Expression.flatArrayLength("arr[0]").arithmeticText());
        assertEquals("flat_array_len(#pk)", Expression.flatArrayLength("#pk").arithmeticText());
        assertEquals("flat_array_len(@x)", Expression.flatArrayLength("@x").arithmeticText());
        assertEquals("flat_array_len(now)", Expression.flatArrayLength("now").arithmeticText());
        assertEquals("flat_array_len(flat_array_len)", Expression.flatArrayLength("flat_array_len").arithmeticText());
        assertEquals("flat_array_len(empty)", Expression.flatArrayLength("empty").arithmeticText());
        assertEquals("flat_array_len(\"true\")", Expression.flatArrayLength("true").arithmeticText());
        assertEquals("flat_array_len(\"False\")", Expression.flatArrayLength("False").arithmeticText());
        assertEquals("flat_array_len(\"NULL\")", Expression.flatArrayLength("NULL").arithmeticText());
        assertEquals("flat_array_len(\"not\")", Expression.flatArrayLength("not").arithmeticText());
        assertEquals("flat_array_len(\"Select\")", Expression.flatArrayLength("Select").arithmeticText());
        assertEquals("flat_array_len(\"equal_position\")", Expression.flatArrayLength("equal_position").arithmeticText());
        assertEquals("flat_array_len(\"123\")", Expression.flatArrayLength("123").arithmeticText());
        assertEquals("flat_array_len(\"a+b\")", Expression.flatArrayLength("a+b").arithmeticText());
        assertEquals("flat_array_len(\"a.*\")", Expression.flatArrayLength("a.*").arithmeticText());
        assertEquals("flat_array_len(\"a\\\"b\")", Expression.flatArrayLength("a\"b").arithmeticText());
        assertEquals("flat_array_len(\"цена\")", Expression.flatArrayLength("цена").arithmeticText());
        assertEquals("now(sec)", Expression.now().arithmeticText());
        assertEquals("now(msec)", Expression.now(TimeUnit.MILLIS).arithmeticText());
    }

    @Test
    public void testStandaloneFunctionKeepsFunctionWireType() {
        ByteBuffer buffer = new ByteBuffer();
        Expression.now().serializeWhere(buffer);
        assertEquals(2, new ByteBuffer(buffer.bytes()).rewind().getVarUInt());
    }
}
