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

import ru.rt.restream.reindexer.Query;
import ru.rt.restream.reindexer.TimeUnit;

/**
 * Represents a Reindexer expression, provides factory methods to creates different types of {@code Expression}.
 *
 * @see FieldExpression
 * @see LiteralExpression
 * @see ArithmeticExpression
 * @see StringExpression
 * @see NowFunction
 * @see FlatArrayLengthFunction
 * @see SerialFunction
 * @see SubQueryExpression
 */
public interface Expression {

    /**
     * Creates a {@link FieldExpression} to use for field comparison.
     *
     * @param field the field name to use
     * @return the {@link FieldExpression} to use
     */
    static FieldExpression field(String field) {
        return new FieldExpression(field);
    }

    /**
     * Creates a {@link LiteralExpression} to use for literal values comparison.
     * <p>
     * Note: the expression expects raw values, the data type conversion is not supported.
     *
     * @param values the values to use
     * @return the {@link LiteralExpression} to use
     */
    static LiteralExpression values(Object... values) {
        return new LiteralExpression(values);
    }

    /**
     * Creates a {@link StringExpression} to use for arithmetical expressions e.g., {@code now() - 1 * 24 * 60 * 60}.
     * <p>
     * Use {@link #arithmetic(String)} for expressions in {@code WHERE} conditions.
     *
     * @param expressionString the expression string to use
     * @return the {@link StringExpression} to use
     */
    static StringExpression string(String expressionString) {
        return new StringExpression(expressionString);
    }

    /**
     * Creates an {@link ArithmeticExpression} for either side of a {@code WHERE} condition.
     * The expression uses SQL arithmetic syntax and is parsed by the server at query execution time.
     * It can be compared with a field, literal values, another arithmetic expression, a subquery,
     * {@link #now()} or {@link #flatArrayLength(String)}.
     * <pre>{@code
     * query.where(Expression.arithmetic("price * 2"), Query.Condition.GT, Expression.values(100));
     * query.where(Expression.field("timestamp"), Query.Condition.GE,
     *         Expression.arithmetic("now(msec) - 60000"));
     * query.where(Expression.arithmetic("price * 2"), Query.Condition.LT, Expression.now());
     * }</pre>
     * A field name that is not a plain identifier must be double-quoted inside the string,
     * for example {@code flat_array_len("a+b")}.
     * Use {@link #string(String)} for expressions assigned by {@code setExpression} or precepts.
     *
     * @param expressionString the expression in SQL arithmetic syntax
     * @return the {@link ArithmeticExpression} to use
     * @throws NullPointerException if {@code expressionString} is null
     */
    static ArithmeticExpression arithmetic(String expressionString) {
        return new ArithmeticExpression(expressionString);
    }

    /**
     * Creates a {@link NowFunction} to use for date comparison, defaults to {@link TimeUnit#SECONDS} time unit.
     * The function can be compared with a field or an arithmetic expression on either side.
     *
     * @return the {@link NowFunction} to use
     */
    static NowFunction now() {
        return now(TimeUnit.SECONDS);
    }

    /**
     * Creates a {@link NowFunction} to use for date comparison with the specified {@code timeUnit}.
     *
     * @param unit the name of {@link TimeUnit} to use
     * @return the {@link NowFunction} to use
     */
    static NowFunction now(String unit) {
        return now(TimeUnit.fromName(unit));
    }

    /**
     * Creates a {@link NowFunction} to use for date comparison with the specified {@code timeUnit}.
     *
     * @param unit the {@link TimeUnit} to use
     * @return the {@link NowFunction} to use
     */
    static NowFunction now(TimeUnit unit) {
        return new NowFunction(unit);
    }

    /**
     * Creates a {@link FlatArrayLengthFunction} to use for array comparison.
     * The function can be compared with an arithmetic expression on either side.
     * A field name that is not a plain identifier is quoted when that comparison is serialized.
     *
     * @param fieldName the field name to use
     * @return the {@link FlatArrayLengthFunction} to use
     */
    static FlatArrayLengthFunction flatArrayLength(String fieldName) {
        return new FlatArrayLengthFunction(fieldName);
    }

    /**
     * Creates a {@link SerialFunction} to use for unique id generation.
     *
     * @return the {@link SerialFunction} to use
     */
    static SerialFunction serial() {
        return SerialFunction.INSTANCE;
    }

    /**
     * Creates a {@link SubQueryExpression} to use for comparison.
     *
     * @param subQuery the sub {@link Query} to use
     * @return the {@link SubQueryExpression} to use
     */
    static SubQueryExpression subQuery(Query<?> subQuery) {
        return new SubQueryExpression(subQuery);
    }

}
