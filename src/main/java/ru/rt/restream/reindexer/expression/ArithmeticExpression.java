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

import ru.rt.restream.reindexer.binding.cproto.ByteBuffer;

import java.util.Objects;

/**
 * An arithmetic expression used on either side of a {@code WHERE} condition.
 * Supports field names, numeric literals, {@code +}, {@code -}, {@code *}, {@code /},
 * parentheses and functions such as {@code now(msec)} and {@code flat_array_len(items)}.
 * The server parses and evaluates the expression when the query is executed.
 * <p>
 * Example: {@code query.where(Expression.arithmetic("price * 2"), Condition.GT, Expression.values(100))}.
 *
 * @see Expression#arithmetic(String)
 */
public final class ArithmeticExpression implements WhereExpression {

    private static final int EXPRESSION_TYPE = 4;

    private final String expressionString;

    ArithmeticExpression(String expressionString) {
        this.expressionString = Objects.requireNonNull(expressionString, "expressionString cannot be null");
    }

    @Override
    public void serializeWhere(ByteBuffer buffer) {
        buffer.putVarUInt32(EXPRESSION_TYPE);
        buffer.putVString(expressionString);
    }

    @Override
    public String toString() {
        return expressionString;
    }

}
