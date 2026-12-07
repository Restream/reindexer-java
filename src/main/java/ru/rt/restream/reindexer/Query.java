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
package ru.rt.restream.reindexer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.rt.restream.reindexer.annotations.Hnsw;
import ru.rt.restream.reindexer.annotations.Ivf;
import ru.rt.restream.reindexer.annotations.VecBf;
import ru.rt.restream.reindexer.binding.QueryResult;
import ru.rt.restream.reindexer.binding.RequestContext;
import ru.rt.restream.reindexer.binding.TransactionContext;
import ru.rt.restream.reindexer.binding.cproto.ByteBuffer;
import ru.rt.restream.reindexer.binding.cproto.cjson.PayloadType;
import ru.rt.restream.reindexer.expression.WhereExpression;
import ru.rt.restream.reindexer.expression.ArithmeticExpression;
import ru.rt.restream.reindexer.expression.Expression;
import ru.rt.restream.reindexer.expression.FieldExpression;
import ru.rt.restream.reindexer.expression.FlatArrayLengthFunction;
import ru.rt.restream.reindexer.expression.NowFunction;
import ru.rt.restream.reindexer.expression.SetExpression;
import ru.rt.restream.reindexer.util.JsonSerializer;
import ru.rt.restream.reindexer.util.Pair;
import ru.rt.restream.reindexer.vector.params.KnnSearchParam;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

import static ru.rt.restream.reindexer.QueryLogBuilder.AggregateType.AVG;
import static ru.rt.restream.reindexer.QueryLogBuilder.AggregateType.DISTINCT;
import static ru.rt.restream.reindexer.QueryLogBuilder.AggregateType.MAX;
import static ru.rt.restream.reindexer.QueryLogBuilder.AggregateType.MIN;
import static ru.rt.restream.reindexer.QueryLogBuilder.AggregateType.SUM;
import static ru.rt.restream.reindexer.QueryLogBuilder.QueryType.DELETE;
import static ru.rt.restream.reindexer.QueryLogBuilder.QueryType.SELECT;
import static ru.rt.restream.reindexer.QueryLogBuilder.QueryType.UPDATE;
import static ru.rt.restream.reindexer.binding.Consts.INNER_JOIN;
import static ru.rt.restream.reindexer.binding.Consts.LEFT_JOIN;
import static ru.rt.restream.reindexer.binding.Consts.MERGE;
import static ru.rt.restream.reindexer.binding.Consts.MODE_ACCURATE_TOTAL;
import static ru.rt.restream.reindexer.binding.Consts.OR_INNER_JOIN;
import static ru.rt.restream.reindexer.binding.Consts.QUERY_FORMAT_V1;
import static ru.rt.restream.reindexer.binding.Consts.QUERY_FORMAT_V2;
import static ru.rt.restream.reindexer.binding.Consts.VALUE_STRING;

/**
 * An instance of this class provides methods for building a query for database objects.
 */
public class Query<T> {

    private static final Logger LOGGER = LoggerFactory.getLogger(Query.class);
    private static final int DEFAULT_FETCH_COUNT = 100;

    private static final int OP_OR = 1;
    private static final int OP_AND = 2;
    private static final int OP_NOT = 3;

    private static final int AGG_SUM = 0;
    private static final int AGG_AVG = 1;
    private static final int AGG_FACET = 2;
    private static final int AGG_MIN = 3;
    private static final int AGG_MAX = 4;
    private static final int AGG_DISTINCT = 5;

    private static final int QUERY_CONDITION = 0;
    private static final int QUERY_DISTINCT = 1;
    private static final int QUERY_SORT_INDEX = 2;
    private static final int QUERY_JOIN_ON = 3;
    private static final int QUERY_LIMIT = 4;
    private static final int QUERY_OFFSET = 5;
    private static final int QUERY_REQ_TOTAL = 6;
    private static final int QUERY_DEBUG_LEVEL = 7;
    private static final int QUERY_AGGREGATION = 8;
    private static final int QUERY_SELECT_FILTER = 9;
    private static final int QUERY_SELECT_FUNCTION = 10;
    private static final int QUERY_END = 11;
    private static final int QUERY_EXPLAIN = 12;
    private static final int QUERY_EQUAL_POSITION = 13;
    private static final int QUERY_UPDATE_FIELD = 14;
    private static final int QUERY_AGGREGATION_LIMIT = 15;
    private static final int QUERY_AGGREGATION_OFFSET = 16;
    private static final int QUERY_AGGREGATION_SORT = 17;
    private static final int QUERY_OPEN_BRACKET = 18;
    private static final int QUERY_CLOSE_BRACKET = 19;
    private static final int QUERY_JOIN_CONDITION = 20;
    private static final int QUERY_DROP_FIELD = 21;
    private static final int QUERY_UPDATE_OBJECT = 22;
    private static final int QUERY_WITH_RANK = 23;
    private static final int QUERY_STRICT_MODE = 24;
    private static final int QUERY_UPDATE_FIELD_V2 = 25;
    private static final int QUERY_BETWEEN_FIELDS_CONDITION = 26;
    private static final int QUERY_ALWAYS_FALSE_CONDITION = 27;
    private static final int QUERY_ALWAYS_TRUE_CONDITION = 28;
    private static final int QUERY_SUB_QUERY_CONDITION = 29;
    private static final int QUERY_FIELD_SUB_QUERY_CONDITION = 30;
    private static final int QUERY_LOCAL = 31;
    private static final int QUERY_KNN_CONDITION = 32;
    private static final int QUERY_EXPRESSION_CONDITION = 36;

    /**
     * Condition types.
     */
    public enum Condition {
        /**
         * Index contains any non-null value.
         */
        ANY(0),

        /**
         * Index contains a value equal to the passed to condition
         */
        EQ(1),

        /**
         * Index contains a value, that is lower than the passed to condition
         */
        LT(2),

        /**
         * Index contains a value, that is lower or equal to the value passed to condition
         */
        LE(3),

        /**
         * Index contains a value, that is greater than the passed to condition
         */
        GT(4),

        /**
         * Index contains a value, that is greater or equal to the value passed to condition
         */
        GE(5),

        /**
         * Index contains a value, that is between the values passed to condition
         */
        RANGE(6),

        /**
         * Index contains a value, that belongs to the set of values passed to condition
         */
        SET(7),

        /**
         * Index contains all values from the set of values passed to condition
         */
        ALLSET(8),

        /**
         * Index contains an empty value
         */
        EMPTY(9),

        /**
         * Index String like pattern
         */
        LIKE(10);

        private final int code;

        Condition(int code) {
            this.code = code;
        }
    }

    private final Reindexer reindexer;

    private final ByteBuffer buffer = new ByteBuffer();

    private int nextOperation = OP_AND;

    private final ReindexerNamespace<T> namespace;

    private final TransactionContext transactionContext;

    private int fetchCount = DEFAULT_FETCH_COUNT;

    private final List<Query<?>> joinQueries = new ArrayList<>();

    private final List<String> joinFields = new ArrayList<>();

    private final List<Query<?>> mergeQueries = new ArrayList<>();

    private final List<ReindexerNamespace<?>> namespaces = new ArrayList<>();

    private final Deque<Integer> openedBrackets = new ArrayDeque<>();

    private final QueryLogBuilder logBuilder = new QueryLogBuilder();

    private int queryCount = 0;

    private int joinType;

    private Query<?> root;

    Query(Reindexer reindexer, ReindexerNamespace<T> namespace, TransactionContext transactionContext) {
        logBuilder.namespace(namespace.getName());
        this.reindexer = reindexer;
        this.namespace = namespace;
        this.transactionContext = transactionContext;
        buffer.putUInt8(0);
        buffer.putVString(namespace.getName());
    }

    /**
     * Selects only {@code fields} of items, another fields will be omitted.
     *
     * @param fields fields to select
     * @return the {@link Query} for further customizations
     */
    public Query<T> select(String... fields) {
        for (String field : fields) {
            logBuilder.select(field);
            buffer.putVarUInt32(QUERY_SELECT_FILTER).putVString(field);
        }
        return this;
    }

    /**
     * Selects all {@code fields} of items, including vector fields.
     *
     * @return the {@link Query} for further customizations
     */
    public Query<T> selectAllFields() {
        return select("*", "vectors()");
    }

    /**
     * Inner joins 2 queries, alias for {@link #innerJoin(Query, String)}.
     * <p>
     * Nested joins are supported the same way as in {@link #innerJoin(Query, String)}.
     *
     * @param <J>       type of joined items
     * @param joinQuery query to join
     * @param field     parameter serves as unique identifier for the join between queries. If left side namespace has
     *                  {@link ru.rt.restream.reindexer.annotations.Transient} field with the same name, that field will
     *                  be populated with join results
     * @return this {@link Query} for further customizations
     */
    public <J> Query<T> join(Query<J> joinQuery, String field) {
        return innerJoin(joinQuery, field);
    }

    /**
     * Inner joins 2 queries.
     * <p>
     * {@code joinQuery} may itself contain nested inner/left joins; attach those joins to the subquery
     * before passing it here. Nested joins require QueryFormatV2 (always used by builtin; negotiated for
     * cproto). With QueryFormatV1 {@link #execute()} throws {@link IllegalStateException}.
     * <p>
     * Call {@link #on(String, Condition, String)} on the join subquery, not on this query:
     * <pre>{@code
     * Query<Location> locations = db.query("locations", Location.class)
     *         .on("locationId", EQ, "id");
     * Query<Author> authors = db.query("authors", Author.class)
     *         .innerJoin(locations, "locations")
     *         .on("authorId", EQ, "id");
     * db.query("books", Book.class).innerJoin(authors, "authors").toList();
     * }</pre>
     *
     * @param <J>       type of joined items
     * @param joinQuery query to join
     * @param field     parameter serves as unique identifier for the join between queries. If left side namespace has
     *                  {@link ru.rt.restream.reindexer.annotations.Transient} field with the same name, that field will
     *                  be populated with join results
     * @return this {@link Query} for further customizations
     */
    public <J> Query<T> innerJoin(Query<J> joinQuery, String field) {
        if (nextOperation == OP_OR) {
            nextOperation = OP_AND;
            return join(joinQuery, field, OR_INNER_JOIN);
        }

        return join(joinQuery, field, INNER_JOIN);
    }

    /**
     * Left joins 2 queries.
     * <p>
     * Nested joins are supported the same way as in {@link #innerJoin(Query, String)}.
     *
     * @param <J>       type of joined items
     * @param joinQuery query to join
     * @param field     parameter serves as unique identifier for the join between queries. If left side namespace has
     *                  {@link ru.rt.restream.reindexer.annotations.Transient} field with the same name, that field will
     *                  be populated with join results
     * @return this {@link Query} for further customizations
     */
    public <J> Query<T> leftJoin(Query<J> joinQuery, String field) {
        return join(joinQuery, field, LEFT_JOIN);
    }

    private <J> Query<T> join(Query<J> joinQuery, String field, int joinType) {
        logBuilder.join(joinQuery.logBuilder, joinType);
        if (joinQuery.root != null) {
            throw new IllegalStateException("query.join call on already joined query. You should create new Query");
        }

        if (joinType != LEFT_JOIN) {
            buffer.putVarUInt32(QUERY_JOIN_CONDITION);
            buffer.putVarUInt32(joinType);
            buffer.putVarUInt32(joinQueries.size()); // index of join query
        }

        joinQuery.joinType = joinType;
        joinQuery.root = this;
        joinQueries.add(joinQuery);
        joinFields.add(field);
        return this;
    }

    /**
     * Specify the join condition.
     * <p>
     * Call this on the join subquery (the right side), before or after attaching it with
     * {@link #innerJoin(Query, String)} / {@link #leftJoin(Query, String)}.
     *
     * @param joinField the join field of the left side of the join
     * @param condition the joining condition. {@link Condition}
     * @param joinIndex the join index of the right side of the join
     * @return the {@link Query} for further customizations
     */
    public Query<T> on(String joinField, Condition condition, String joinIndex) {
        logBuilder.on(nextOperation, joinField, condition.code, joinIndex);
        buffer.putVarUInt32(QUERY_JOIN_ON);
        buffer.putVarUInt32(nextOperation);
        buffer.putVarUInt32(condition.code);
        buffer.putVString(joinField);
        buffer.putVString(joinIndex);
        nextOperation = OP_AND;
        return this;
    }

    /**
     * Merge 2 queries of the same type.
     *
     * @param mergeQuery query to merge
     * @return the {@link Query} for further customizations
     */
    public Query<T> merge(Query<T> mergeQuery) {
        logBuilder.merge(mergeQuery.logBuilder);
        mergeQueries.add(mergeQuery);
        return this;
    }

    /**
     * The 'is NULL' condition is supported only by 'sparse' or 'array' indexes.
     *
     * @param indexName index name
     * @return the {@link Query} for further customizations
     */
    public Query<T> isNull(String indexName) {
        return where(indexName, Condition.EMPTY);
    }

    /**
     * The 'NOT NULL' condition is supported only by 'sparse' or 'array' indexes.
     *
     * @param indexName index name
     * @return the {@link Query} for further customizations
     */
    public Query<T> isNotNull(String indexName) {
        return where(indexName, Condition.ANY);
    }

    /**
     * Query with a String like pattern.
     *
     * @param indexName index name
     * @param pattern   String like pattern
     * @return the {@link Query} for further customizations
     */
    public Query<T> like(String indexName, String pattern) {
        return where(indexName, Condition.LIKE, pattern);
    }

    /**
     * Queries are possible only on the indexed fields, marked with reindex annotation.
     *
     * @param indexName index name
     * @param condition condition value {@link Condition}
     * @param values    values to match
     * @return the {@link Query} for further customizations
     */
    public Query<T> where(String indexName, Condition condition, Collection<?> values) {
        if (values == null) {
            values = Collections.emptyList();
        }
        return where(indexName, condition, values.toArray());
    }

    /**
     * Queries are possible only on the indexed fields, marked with reindex annotation.
     *
     * @param indexName index name
     * @param condition condition value {@link Condition}
     * @param values    values to match
     * @return the {@link Query} for further customizations
     */
    public Query<T> where(String indexName, Condition condition, Object... values) {
        logBuilder.where(nextOperation, indexName, condition.code, values);
        buffer.putVarUInt32(QUERY_CONDITION)
                .putVString(indexName)
                .putVarUInt32(nextOperation)
                .putVarUInt32(condition.code);

        this.nextOperation = OP_AND;
        this.queryCount++;

        buffer.putVarUInt32(values.length);
        for (Object key : values) {
            buffer.putValue(key);
        }

        return this;
    }

    /**
     * Queries are possible only on the indexed fields, marked with reindex annotation.
     *
     * @param subquery query returning aggregated values
     * @param condition condition value {@link Condition}
     * @param values    values to match
     * @return the {@link Query} for further customizations
     */
    public Query<T> where(Query<?> subquery, Condition condition, Collection<?> values) {
        if (values == null) {
            values = Collections.emptyList();
        }
        return where(subquery, condition, values.toArray());
    }

    /**
     * Queries are possible only on the indexed fields, marked with reindex annotation.
     *
     * @param subquery query returning aggregated values
     * @param condition condition value {@link Condition}
     * @param values    values to match
     * @return the {@link Query} for further customizations
     */
    public Query<T> where(Query<?> subquery, Condition condition, Object... values) {
        logBuilder.where(nextOperation, subquery, condition.code, values);
        buffer.putVarUInt32(QUERY_SUB_QUERY_CONDITION)
                .putVarUInt32(nextOperation)
                .putVBytes(subquery.bytes())
                .putVarUInt32(condition.code);

        this.nextOperation = OP_AND;
        this.queryCount++;

        buffer.putVarUInt32(values.length);
        for (Object key : values) {
            buffer.putValue(key);
        }

        return this;
    }

    /**
     * Queries are possible only on the indexed fields, marked with reindex annotation.
     *
     * @param indexName index name
     * @param condition condition value {@link Condition}
     * @param subquery query returning aggregated values
     * @return the {@link Query} for further customizations
     */
    public Query<T> where(String indexName, Condition condition, Query<?> subquery) {
        logBuilder.where(nextOperation, indexName, condition.code, subquery);
        buffer.putVarUInt32(QUERY_FIELD_SUB_QUERY_CONDITION)
                .putVarUInt32(nextOperation)
                .putVString(indexName)
                .putVarUInt32(condition.code)
                .putVBytes(subquery.bytes());

        this.nextOperation = OP_AND;
        this.queryCount++;

        return this;
    }

    /**
     * Where predicate between {@code left} and {@code right} expressions using {@code condition}.
     * Supported combinations:
     * <ul>
     *     <li>{@link Expression#field(String) field} condition {@link Expression#values(Object...) values}</li>
     *     <li>{@link Expression#field(String) field} condition {@link Expression#now(TimeUnit) now(unit)}</li>
     *     <li>{@link Expression#field(String) field} condition {@link Expression#flatArrayLength(String) flat_array_len(field)}</li>
     *     <li>{@link Expression#field(String) field} condition {@link Expression#subQuery(Query) subquery}</li>
     *     <li>{@link Expression#field(String) field} condition {@link Expression#field(String) field}</li>
     *     <li>{@link Expression#flatArrayLength(String) flat_array_len(field)} condition {@link Expression#values(Object...) values}</li>
     *     <li>{@link Expression#flatArrayLength(String) flat_array_len(field)} condition {@link Expression#subQuery(Query) subquery}</li>
     *     <li>{@link Expression#subQuery(Query) subquery} condition {@link Expression#values(Object...) values}</li>
     *     <li>{@link Expression#subQuery(Query) subquery} condition {@link Expression#now(TimeUnit) now(unit)}</li>
     *     <li>{@link Expression#subQuery(Query) subquery} condition {@link Expression#flatArrayLength(String) flat_array_len(field)}</li>
     *     <li>{@link Expression#arithmetic(String) arithmetic} condition field, values, arithmetic or subquery</li>
     *     <li>field, values or subquery condition {@link Expression#arithmetic(String) arithmetic}</li>
     *     <li>{@link Expression#arithmetic(String) arithmetic} condition {@link Expression#now() now} or
     *     {@link Expression#flatArrayLength(String) flat_array_len}</li>
     *     <li>{@link Expression#now() now} or {@link Expression#flatArrayLength(String) flat_array_len}
     *     condition {@link Expression#arithmetic(String) arithmetic}</li>
     *     <li>{@link Expression#now() now} condition {@link Expression#field(String) field}</li>
     * </ul>
     * Example: {@code where(Expression.field("created_at"), Condition.LE, Expression.now())}
     * or {@code where(Expression.now(), Condition.GT, Expression.field("created_at"))}.
     * <p>
     * Arithmetic example: {@code where(Expression.arithmetic("price * 2"), Condition.GT, Expression.values(100))}.
     * Arithmetic expressions are parsed by the server when the query is executed and may also be used
     * in filters for update and delete queries. {@code Expression.now()} can stand on either side of a field
     * or an arithmetic expression. On the left of a field, and beside arithmetic, the connector sends it as
     * arithmetic text. {@code Expression.flatArrayLength()} can stand on either side of an arithmetic expression;
     * the connector sends it as arithmetic text.
     * To embed a function in a larger expression, use {@code Expression.arithmetic("now(msec) - 60000")}
     * or {@code Expression.arithmetic("flat_array_len(\"items\") + 1")}. A field name that is not a plain
     * identifier must be double-quoted inside that string.
     *
     * @param left      the left operand {@link Expression} to use
     * @param condition the {@link Condition} to use
     * @param right     the right operand {@link Expression} to use
     * @return the {@link Query} for further customizations
     * @see Expression for factory methods to build different types of expressions
     */
    public Query<T> where(WhereExpression left, Condition condition, WhereExpression right) {
        Objects.requireNonNull(left, "left expression cannot be null");
        Objects.requireNonNull(right, "right expression cannot be null");

        WhereExpression leftOperand = adaptWhereOperand(left, right, true);
        WhereExpression rightOperand = adaptWhereOperand(right, left, false);

        logBuilder.where(nextOperation, leftOperand, condition.code, rightOperand);

        buffer.putVarUInt32(QUERY_EXPRESSION_CONDITION);

        leftOperand.serializeWhere(buffer);

        buffer.putVarUInt32(nextOperation);
        buffer.putVarUInt32(condition.code);

        rightOperand.serializeWhere(buffer);

        nextOperation = OP_AND;
        queryCount++;

        return this;
    }

    private static WhereExpression adaptWhereOperand(WhereExpression operand, WhereExpression other, boolean leftSide) {
        if (leftSide && operand instanceof NowFunction && other instanceof FieldExpression) {
            return Expression.arithmetic(((NowFunction) operand).arithmeticText());
        }
        if (!(other instanceof ArithmeticExpression)) {
            return operand;
        }
        if (operand instanceof NowFunction) {
            return Expression.arithmetic(((NowFunction) operand).arithmeticText());
        }
        if (operand instanceof FlatArrayLengthFunction) {
            return Expression.arithmetic(((FlatArrayLengthFunction) operand).arithmeticText());
        }
        return operand;
    }

    /**
     * The condition are possible only on the vector indexed fields,
     * marked with {@link Hnsw}, {@link Ivf}, {@link VecBf} annotations.
     *
     * <p>It is not possible to use multiple KNN-conditions in a single query or combine it with fulltext condtions.
     *
     * @param indexName index name
     * @param vector    condition value
     * @param params    parameter set depends on the specific index type
     * @return the {@link Query} for further customizations
     */
    public Query<T> whereKnn(String indexName, float[] vector, KnnSearchParam params) {
        logBuilder.whereKnn(nextOperation, indexName, vector, params);
        buffer.putVarUInt32(QUERY_KNN_CONDITION)
                .putVString(indexName)
                .putVarUInt32(nextOperation)
                .putFloatVector(vector);

        params.serializeBy(buffer);

        this.nextOperation = OP_AND;
        this.queryCount++;

        return this;
    }

    /**
     * Where - Add comparing two fields where condition to DB query.
     *
     * @param firstField  the first field to use
     * @param condition   the {@link Condition} to use
     * @param secondField the second field to use
     * @return the {@link Query} for further customizations
     */
    public Query<T> whereBetweenFields(String firstField, Condition condition, String secondField) {
        logBuilder.whereBetweenFields(nextOperation, firstField, condition.code, secondField);
        buffer.putVarUInt32(QUERY_BETWEEN_FIELDS_CONDITION)
                .putVarUInt32(nextOperation)
                .putVString(firstField)
                .putVarUInt32(condition.code)
                .putVString(secondField);
        nextOperation = OP_AND;
        queryCount++;
        return this;
    }

    /**
     * Request to return the rank value of each document in the query result.
     */
    public Query<T> withRank() {
        logBuilder.withRank();
        buffer.putVarUInt32(QUERY_WITH_RANK);
        return this;
    }

    /**
     * Open bracket for where condition to DB query
     *
     * @return the {@link Query} for further customizations
     */
    public Query<T> openBracket() {
        logBuilder.openBracket(nextOperation);
        buffer.putVarUInt32(QUERY_OPEN_BRACKET);
        buffer.putVarUInt32(nextOperation);
        nextOperation = OP_AND;
        this.openedBrackets.add(this.queryCount++);
        return this;
    }

    /**
     * Close bracket for where condition to DB query
     *
     * @return the {@link Query} for further customizations
     */
    public Query<T> closeBracket() {
        logBuilder.closeBracket();
        if (nextOperation != OP_AND) {
            throw new RuntimeException("Operation before close bracket");
        }
        if (openedBrackets.size() < 1) {
            throw new RuntimeException("Close bracket before open it");
        }
        buffer.putVarUInt32(QUERY_CLOSE_BRACKET);
        openedBrackets.pollLast();
        return this;
    }

    /**
     * Next condition will added with OR
     *
     * @return the {@link Query} for further customizations
     */
    public Query<T> or() {
        this.nextOperation = OP_OR;
        return this;
    }

    /**
     * Next condition will added with NOT
     *
     * @return the {@link Query} for further customizations
     */
    public Query<T> not() {
        this.nextOperation = OP_NOT;
        return this;
    }

    /**
     * Add where condition to DB query with interface args for composite indexes.
     *
     * @param indexName composite index name
     * @param condition condition value {@link Condition}
     * @param values    values of composite index to match
     * @return the {@link Query} for further customizations
     */
    public Query<T> whereComposite(String indexName, Condition condition, Object... values) {
        where(indexName, condition, new Object[]{values});
        return this;
    }

    /**
     * Get list of unique values of the field.
     *
     * @param field item field
     * @return the {@link Query} for further customizations
     */
    public Query<T> aggregateDistinct(String field) {
        logBuilder.aggregate(DISTINCT, field);
        buffer.putVarUInt32(QUERY_AGGREGATION).putVarUInt32(AGG_DISTINCT).putVarUInt32(1).putVString(field);
        return this;
    }

    /**
     * Get sum field value.
     *
     * @param field item field
     * @return the {@link Query} for further customizations
     */
    public Query<T> aggregateSum(String field) {
        logBuilder.aggregate(SUM, field);
        buffer.putVarUInt32(QUERY_AGGREGATION).putVarUInt32(AGG_SUM).putVarUInt32(1).putVString(field);
        return this;
    }

    /**
     * Get average field value.
     *
     * @param field item field
     * @return the {@link Query} for further customizations
     */
    public Query<T> aggregateAvg(String field) {
        logBuilder.aggregate(AVG, field);
        buffer.putVarUInt32(QUERY_AGGREGATION).putVarUInt32(AGG_AVG).putVarUInt32(1).putVString(field);
        return this;
    }

    /**
     * Get minimum field value.
     *
     * @param field item field
     * @return the {@link Query} for further customizations
     */
    public Query<T> aggregateMin(String field) {
        logBuilder.aggregate(MIN, field);
        buffer.putVarUInt32(QUERY_AGGREGATION).putVarUInt32(AGG_MIN).putVarUInt32(1).putVString(field);
        return this;
    }

    /**
     * Get maximum field value.
     *
     * @param field item field
     * @return the {@link Query} for further customizations
     */
    public Query<T> aggregateMax(String field) {
        logBuilder.aggregate(MAX, field);
        buffer.putVarUInt32(QUERY_AGGREGATION).putVarUInt32(AGG_MAX).putVarUInt32(1).putVString(field);
        return this;
    }

    /**
     * Get fields facet value. Applicable to multiple data fields and the result of that could be sorted by any data
     * column or 'count' and cut off by offset and limit. In order to support this functionality this method
     * returns AggregationFacetRequest which has methods sort, limit and offset.
     *
     * @param fields any data column name or 'count', fields should not be empty
     * @return the {@link AggregationFacetRequest} for further customizations
     */
    public AggregationFacetRequest aggregateFacet(String... fields) {
        AggregationFacetRequest facet = new AggregationFacetRequest();
        logBuilder.aggregate(facet, fields);
        buffer.putVarUInt32(QUERY_AGGREGATION).putVarUInt32(AGG_FACET).putVarUInt32(fields.length);
        for (String field : fields) {
            buffer.putVString(field);
        }
        return facet;
    }

    /**
     * Builder for a facet aggregation.
     */
    public class AggregationFacetRequest {

        /**
         * Limit facet aggregation results.
         *
         * @param limit facet aggregation limit
         * @return the {@link AggregationFacetRequest} for further customizations
         */
        public AggregationFacetRequest limit(int limit) {
            logBuilder.facetLimit(this, limit);
            buffer.putVarUInt32(QUERY_AGGREGATION_LIMIT).putVarUInt32(limit);
            return this;
        }

        /**
         * Set offset of the facet aggregation results.
         *
         * @param offset facet aggregation offset
         * @return the {@link AggregationFacetRequest} for further customizations
         */
        public AggregationFacetRequest offset(int offset) {
            logBuilder.facetOffset(this, offset);
            buffer.putVarUInt32(QUERY_AGGREGATION_OFFSET).putVarUInt32(offset);
            return this;
        }

        /**
         * Sort facets by field value.
         *
         * @param field item field. Use field 'count' to sort by facet's count value
         * @param desc  true if descending order
         * @return the {@link AggregationFacetRequest} for further customizations
         */
        public AggregationFacetRequest sort(String field, boolean desc) {
            logBuilder.facetSort(this, field, desc);
            buffer.putVarUInt32(QUERY_AGGREGATION_SORT).putVString(field);
            if (desc) {
                buffer.putVarUInt32(1);
            } else {
                buffer.putVarUInt32(0);
            }
            return this;
        }

    }


    /**
     * Calculate the total count of matching documents.
     *
     * @return the {@link Query} for further customizations
     */
    public Query<T> reqTotal() {
        logBuilder.reqTotal();
        buffer.putVarUInt32(QUERY_REQ_TOTAL)
                .putVarUInt32(MODE_ACCURATE_TOTAL);
        return this;
    }

    /**
     * Limit is used to retrieve records from the namespace in a database and limit the number of items returned based
     * on a limit value
     *
     * @param limit limit value
     * @return the {@link Query} for further customizations
     */
    public Query<T> limit(int limit) {
        if (limit >= 0) {
            logBuilder.limit(limit);
            buffer.putVarUInt32(QUERY_LIMIT)
                    .putVarUInt32(limit);
        }
        return this;
    }

    /**
     * Skip the offset items before start.
     *
     * @param offset offset value
     * @return the {@link Query} for further customizations
     */
    public Query<T> offset(int offset) {
        if (offset > 0) {
            logBuilder.offset(offset);
            buffer.putVarUInt32(QUERY_OFFSET)
                    .putVarUInt32(offset);
        }
        return this;
    }

    /**
     * Apply sort order to returned from query items. If values argument specified, then items equal to values, if found
     * will be placed in the top positions. For composite indexes values must be []interface{}, with value of each
     * subindex
     *
     * @param index  the index name
     * @param desc   true if sorting in descending order
     * @param values values to match
     * @return the {@link Query} for further customizations
     */
    public Query<T> sort(String index, boolean desc, Object... values) {
        logBuilder.sort(index, desc, values);
        buffer.putVarUInt32(QUERY_SORT_INDEX)
                .putVString(index);
        if (desc) {
            buffer.putVarUInt32(1);
        } else {
            buffer.putVarUInt32(0);
        }

        buffer.putVarUInt32(values.length);
        for (Object value : values) {
            buffer.putValue(value);
        }

        return this;
    }

    /**
     * FetchCount sets the number of items that will be fetched by one operation
     * When fetchCount {@literal <=} 0 query will fetch all results in one operation
     *
     * @param fetchCount items count to fetch
     * @return the {@link Query} for further customizations
     */
    public Query<T> fetchCount(int fetchCount) {
        this.fetchCount = fetchCount;
        return this;
    }

    /**
     * Will execute query, and return stream of items.
     * The returned stream must be closed using the {@link Stream#close()} method or
     * by using a Java 7 try-with-resources block.
     *
     * @return stream of items
     */
    public Stream<T> stream() {
        ResultIterator<T> iterator = execute();
        Spliterator<T> spliterator = Spliterators.spliterator(iterator, iterator.size(), Spliterator.NONNULL);
        return StreamSupport.stream(spliterator, false).onClose(iterator::close);
    }

    /**
     * Will execute query, and return list of items.
     *
     * @return list of items
     */
    public List<T> toList() {
        try (ResultIterator<T> iterator = execute()) {
            List<T> result = new ArrayList<>();
            while (iterator.hasNext()) {
                result.add(iterator.next());
            }
            return result;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Will execute query, and return one item.
     *
     * @return one item
     * @throws IllegalStateException if there are more than one or zero items
     */
    public T getOne() {
        T item = getOneInternal();
        if (item == null) {
            throw new IllegalStateException("Exactly one item expected, but there is zero");
        }
        return item;
    }

    /**
     * Will execute query, and return Optional item.
     *
     * @return Optional item
     * @throws IllegalStateException if there are more than one item
     */
    public Optional<T> findOne() {
        T item = getOneInternal();
        return Optional.ofNullable(item);
    }

    private T getOneInternal() {
        try (ResultIterator<T> iterator = execute()) {
            T item = null;
            if (iterator.hasNext()) {
                item = iterator.next();
            }
            if (iterator.hasNext()) {
                throw new IllegalStateException("Exactly one item expected, but there are more");
            }
            return item;
        } catch (Exception e) {
            throw new RuntimeException(e.getMessage(), e);
        }
    }

    /**
     * Will execute query, and return count of items.
     *
     * @return count of items
     */
    public long count() {
        try (ResultIterator<T> iterator = execute()) {
            return iterator.size();
        }
    }

    /**
     * Will execute query, and return true if the item does not exists.
     *
     * @return true if the item does not exists
     */
    public boolean notExists() {
        return !exists();
    }

    /**
     * Will execute query, and return true if the item exists.
     *
     * @return true if the item exists
     */
    public boolean exists() {
        try (ResultIterator<T> iterator = execute()) {
            return iterator.hasNext();
        }
    }

    /**
     * Will execute query, and return slice of items.
     *
     * @return an iterator over a query result
     */
    public ResultIterator<T> execute() {
        return execute(namespace.getItemClass());
    }

    /**
     * Will execute query, and return slice of items.
     *
     * @param <S>       the item type
     * @param itemClass the item class
     * @return an iterator over a query result
     */
    public <S> ResultIterator<S> execute(Class<S> itemClass) {
        byte[] queryData = buildSelectQueryBytes();
        long[] payloadTypeVersions = getPayloadTypeVersions();

        RequestContext requestContext = transactionContext != null
                ? transactionContext.selectQuery(queryData, fetchCount, payloadTypeVersions, false)
                : reindexer.getBinding().selectQuery(queryData, fetchCount, payloadTypeVersions, false);

        updatePayloadTypes(requestContext.getQueryResult());

        return new QueryResultIterator<>(namespace, itemClass, requestContext, this, fetchCount);
    }

    /**
     * Will execute query, and return slice of items.
     *
     * @return an iterator over a query result
     */
    public QueryResultJsonIterator executeToJson() {
        byte[] queryData = buildSelectQueryBytes();
        long[] payloadTypeVersions = getPayloadTypeVersions();

        RequestContext requestContext = transactionContext != null
                ? transactionContext.selectQuery(queryData, fetchCount, payloadTypeVersions, true)
                : reindexer.getBinding().selectQuery(queryData, fetchCount, payloadTypeVersions, true);

        QueryResult queryResult = requestContext.getQueryResult();

        updatePayloadTypes(queryResult);

        return new QueryResultJsonIterator(requestContext, fetchCount);
    }

    /**
     * Will execute query, and return slice of items and slice of ranks.
     */
    public Pair<List<T>, float[]> executeAllWithRank() {
        try (ResultIterator<T> iterator = execute()) {
            int totalCount = (int) iterator.size();
            float[] ranks = new float[totalCount];
            List<T> items = new ArrayList<>(totalCount);
            int cnt = 0;
            while (iterator.hasNext()) {
                items.add(iterator.next());
                ranks[cnt++] = iterator.getCurrentRank();
            }

            return new Pair<>(items, ranks);
        }
    }

    private void updatePayloadTypes(QueryResult queryResult) {
        for (PayloadType payloadType : queryResult.getPayloadTypes()) {
            ReindexerNamespace<?> namespace = namespaces.get((int) payloadType.getNamespaceId());
            PayloadType currentPayloadType = namespace.getPayloadType();
            if (currentPayloadType == null || currentPayloadType.getVersion() < payloadType.getVersion()
                || currentPayloadType.getStateToken() != payloadType.getStateToken()) {
                namespace.updatePayloadType(payloadType);
            }
        }
    }

    private byte[] buildSelectQueryBytes() {
        logBuilder.type(SELECT);
        if (LOGGER.isDebugEnabled()) {
            debug();
            LOGGER.debug(logBuilder.getSql());
        }

        namespaces.clear();
        namespaces.add(namespace);

        for (Query<?> mergeQuery : mergeQueries) {
            namespaces.add(mergeQuery.namespace);
        }

        int formatVersion = reindexer.getBinding().queryFormatVersion();
        ensureNoMergeNestedInJoin();
        ByteBuffer queryBuffer = new ByteBuffer(getQueryBytes(formatVersion));
        queryBuffer.putVarUInt32(QUERY_END);
        if (formatVersion == QUERY_FORMAT_V2) {
            appendJoinQueries(queryBuffer, namespaces, formatVersion);
            appendMergeQueries(queryBuffer, namespaces, formatVersion);
        } else {
            appendJoinQueriesV1(queryBuffer, true);
            appendMergeQueriesV1(queryBuffer);
        }

        return queryBuffer.bytes();
    }

    private long[] getPayloadTypeVersions() {
        return namespaces.stream()
                .map(ReindexerNamespace::getPayloadType)
                .mapToLong(pt -> pt == null ? 0 : (pt.getVersion() ^ pt.getStateToken()))
                .toArray();
    }

    /**
     * Will execute query, and delete items, matches query.
     */
    public void delete() {
        logBuilder.type(DELETE);
        if (LOGGER.isDebugEnabled()) {
            debug();
            LOGGER.debug(logBuilder.getSql());
        }
        if (transactionContext != null) {
            transactionContext.deleteQuery(toExecutableBytes());
        } else {
            reindexer.getBinding().deleteQuery(toExecutableBytes());
        }
    }

    /**
     * Adds update field request for update query
     *
     * @param fieldName field name
     * @param value     updated value
     * @return the {@link Query} for further customizations
     */
    public Query<T> set(String fieldName, Object value) {
        if (!isPrimitive(value)) {
            setObject(fieldName, value);
            return this;
        }
        logBuilder.set(fieldName, value);
        int cmd = QUERY_UPDATE_FIELD;
        if (value instanceof Collection<?>) { //Not tested
            Collection<?> values = (Collection<?>) value;
            if (values.size() <= 1) {
                cmd = QUERY_UPDATE_FIELD_V2;
            }
            buffer.putVarUInt32(cmd);
            buffer.putVString(fieldName);
            if (cmd == QUERY_UPDATE_FIELD_V2) {
                buffer.putVarUInt32(1);
            }
            buffer.putVarUInt32(values.size());
            for (Object v : values) {
                buffer.putVarUInt32(0);
                buffer.putValue(v);
            }
        } else if (value != null && value.getClass().isArray()) {
            Object[] values = (Object[]) value;
            if (values.length <= 1) {
                cmd = QUERY_UPDATE_FIELD_V2;
            }
            buffer.putVarUInt32(cmd);
            buffer.putVString(fieldName);
            if (cmd == QUERY_UPDATE_FIELD_V2) {
                buffer.putVarUInt32(1);
            }
            buffer.putVarUInt32(values.length);
            for (Object v : values) {
                buffer.putVarUInt32(0);
                buffer.putValue(v);
            }
        } else {
            buffer.putVarUInt32(cmd);
            buffer.putVString(fieldName);
            buffer.putVarUInt32(1);
            buffer.putVarUInt32(0);
            buffer.putValue(value);
        }

        return this;
    }

    /**
     * Updates indexed field by {@link SetExpression}.
     * <p>
     * Example: {@code setExpression("created_at", Expression.string("now() - 1 * 24 * 60 * 60"))}.
     * <p>
     *
     * @param fieldName  the field name to use
     * @param expression the expression to use
     * @return the {@link Query} for further customizations
     * @see Expression for factory methods to build different types of expressions
     */
    public Query<T> setExpression(String fieldName, SetExpression expression) {
        Objects.requireNonNull(expression, "expression cannot be null");

        logBuilder.set(fieldName, expression);

        buffer.putVarUInt32(QUERY_UPDATE_FIELD);
        buffer.putVString(fieldName);

        expression.serializeSet(buffer);

        return this;
    }

    private void setObject(String fieldName, Object value) {
        boolean isArray = false;
        int count = 1;
        List<String> jsons = new ArrayList<>();
        if (value.getClass().isArray()) {
            isArray = true;
            Object[] array = (Object[]) value;
            count = array.length;
            for (Object element : array) {
                String json = JsonSerializer.toJson(element);
                jsons.add(json);
            }
        } else if (value instanceof Collection<?>) {
            isArray = true;
            Collection<?> collection = (Collection<?>) value;
            count = collection.size();
            for (Object element : collection) {
                String json = JsonSerializer.toJson(element);
                jsons.add(json);
            }
        } else {
            String json = JsonSerializer.toJson(value);
            jsons.add(json);
        }
        if (isArray) {
            logBuilder.setObject(fieldName, jsons);
        } else {
            logBuilder.setObject(fieldName, jsons.get(0));
        }
        buffer.putVarUInt32(QUERY_UPDATE_OBJECT);
        buffer.putVString(fieldName);
        buffer.putVarUInt32(count);
        buffer.putVarUInt32(isArray ? 1 : 0);
        for (String json : jsons) {
            buffer.putVarUInt32(0);
            buffer.putVarUInt32(VALUE_STRING);
            buffer.putVString(json);
        }
    }

    private boolean isPrimitive(Object value) {
        if (value instanceof Collection<?>) {
            Collection<?> collection = (Collection<?>) value;
            if (collection.isEmpty()) {
                return true;
            } else {
                Object element = collection.iterator().next();
                return isPrimitive(element);
            }
        } else if (value != null && value.getClass().isArray()) {
            Object[] values = (Object[]) value;
            if (values.length == 0) {
                return true;
            } else {
                Object element = values[0];
                return isPrimitive(element);
            }
        } else {
            return value == null
                    || value instanceof Boolean
                    || value instanceof Number
                    || value instanceof String;
        }
    }

    /**
     * Drop removes field from item within Update statement.
     *
     * @param field field to drop
     * @return the {@link Query} for further customizations
     */
    public Query<T> drop(String field) {
        logBuilder.drop(field);
        buffer.putVarUInt32(QUERY_DROP_FIELD);
        buffer.putVString(field);
        return this;
    }

    private Query<T> debug() {
        buffer.putVarUInt32(QUERY_DEBUG_LEVEL).putVarUInt32(4); //4 - TRACE
        return this;
    }

    /**
     * Will execute query, and update fields in items, which matches query.
     */
    public void update() {
        logBuilder.type(UPDATE);
        if (LOGGER.isDebugEnabled()) {
            debug();
            LOGGER.debug(logBuilder.getSql());
        }
        if (transactionContext != null) {
            transactionContext.updateQuery(toExecutableBytes());
        } else {
            // There are no support for inner joins for update-queries in Java binding,
            // so we are using single pt version
            PayloadType pt = namespace.getPayloadType();
            long tmVersion = pt == null ? 0 : (pt.getVersion() ^ pt.getStateToken());
            reindexer.getBinding().updateQuery(toExecutableBytes(), new long[]{tmVersion});
        }
    }

    /**
     * Return joined queries.
     */
    public List<Query<?>> getJoinQueries() {
        return joinQueries;
    }

    /**
     * Return merged queries.
     */
    public List<Query<?>> getMergeQueries() {
        return mergeQueries;
    }

    /**
     * Return query namespace.
     */
    ReindexerNamespace<T> getNamespace() {
        return namespace;
    }

    /**
     * Get the namespace names that are used in the current query.
     */
    public List<ReindexerNamespace<?>> getNamespaces() {
        return namespaces;
    }

    /**
     * Get the joined fields of the query.
     */
    public List<String> getJoinFields() {
        return joinFields;
    }

    /**
     * Get constructed sql log string.
     *
     * @return SQL-like representation of reindexer query
     */
    String getSql() {
        return logBuilder.getSql();
    }

    public byte[] bytes() {
        return toSubQueryBytes(reindexer.getBinding().queryFormatVersion());
    }

    private byte[] toSubQueryBytes(int formatVersion) {
        if (!joinQueries.isEmpty()) {
            throw new IllegalStateException("Join cannot be in subquery");
        }
        if (!mergeQueries.isEmpty()) {
            throw new IllegalStateException("Merge cannot be in subquery");
        }
        if (formatVersion == QUERY_FORMAT_V2) {
            ByteBuffer queryBuffer = new ByteBuffer(getQueryBytes(formatVersion));
            queryBuffer.putVarUInt32(QUERY_END);
            queryBuffer.putVarUInt32(0);
            queryBuffer.putVarUInt32(0);
            return queryBuffer.bytes();
        }
        return getQueryBytes(formatVersion);
    }

    private byte[] toExecutableBytes() {
        int formatVersion = reindexer.getBinding().queryFormatVersion();
        ensureNoMergeNestedInJoin();
        ByteBuffer queryBuffer = new ByteBuffer(getQueryBytes(formatVersion));
        queryBuffer.putVarUInt32(QUERY_END);
        if (formatVersion == QUERY_FORMAT_V2) {
            appendJoinQueries(queryBuffer, new ArrayList<>(), formatVersion);
            appendMergeQueries(queryBuffer, new ArrayList<>(), formatVersion);
        } else {
            appendJoinQueriesV1(queryBuffer, false);
        }
        return queryBuffer.bytes();
    }

    private byte[] getQueryBytes(int formatVersion) {
        byte[] queryBytes = buffer.bytes();
        if (queryBytes.length == 0) {
            return queryBytes;
        }
        if (formatVersion == QUERY_FORMAT_V2) {
            queryBytes[0] = (byte) QUERY_FORMAT_V2;
            return queryBytes;
        }
        return Arrays.copyOfRange(queryBytes, 1, queryBytes.length);
    }

    private void appendJoinQueries(ByteBuffer target, List<ReindexerNamespace<?>> targetNamespaces, int formatVersion) {
        target.putVarUInt32(joinQueries.size());
        for (Query<?> joinQuery : joinQueries) {
            appendQuery(target, joinQuery, joinQuery.joinType, targetNamespaces, formatVersion);
        }
    }

    private void appendMergeQueries(ByteBuffer target, List<ReindexerNamespace<?>> targetNamespaces, int formatVersion) {
        target.putVarUInt32(mergeQueries.size());
        for (Query<?> mergeQuery : mergeQueries) {
            appendQuery(target, mergeQuery, MERGE, targetNamespaces, formatVersion);
        }
    }

    private void appendQuery(ByteBuffer target, Query<?> query, int queryJoinType,
                             List<ReindexerNamespace<?>> targetNamespaces, int formatVersion) {
        if (queryJoinType != MERGE) {
            targetNamespaces.add(query.namespace);
        }

        target.putVarUInt32(queryJoinType);
        target.writeBytes(query.getQueryBytes(formatVersion));
        target.putVarUInt32(QUERY_END);

        query.appendJoinQueries(target, targetNamespaces, formatVersion);
        query.appendMergeQueries(target, targetNamespaces, formatVersion);
    }

    private void appendJoinQueriesV1(ByteBuffer target, boolean appendNamespaces) {
        if (hasNestedJoins()) {
            throw new IllegalStateException("Nested joins are not supported by QueryFormatV1");
        }
        for (Query<?> joinQuery : joinQueries) {
            if (appendNamespaces) {
                namespaces.add(joinQuery.namespace);
            }
            target.putVarUInt32(joinQuery.joinType);
            target.writeBytes(joinQuery.getQueryBytes(QUERY_FORMAT_V1));
            target.putVarUInt32(QUERY_END);
        }
    }

    private void appendMergeQueriesV1(ByteBuffer target) {
        for (Query<?> mergeQuery : mergeQueries) {
            target.putVarUInt32(MERGE);
            target.writeBytes(mergeQuery.getQueryBytes(QUERY_FORMAT_V1));
            target.putVarUInt32(QUERY_END);

            for (Query<?> joinQuery : mergeQuery.joinQueries) {
                namespaces.add(joinQuery.namespace);
                target.putVarUInt32(joinQuery.joinType);
                target.writeBytes(joinQuery.getQueryBytes(QUERY_FORMAT_V1));
                target.putVarUInt32(QUERY_END);
            }
        }
    }

    private boolean hasNestedJoins() {
        for (Query<?> joinQuery : joinQueries) {
            if (!joinQuery.joinQueries.isEmpty() || joinQuery.hasNestedJoins()) {
                return true;
            }
        }
        for (Query<?> mergeQuery : mergeQueries) {
            if (mergeQuery.hasNestedJoins()) {
                return true;
            }
        }
        return false;
    }

    private void ensureNoMergeNestedInJoin() {
        if (hasMergeNestedInJoin()) {
            throw new IllegalStateException("MERGEs nested into the JOINs are not supported");
        }
    }

    private boolean hasMergeNestedInJoin() {
        for (Query<?> joinQuery : joinQueries) {
            if (!joinQuery.mergeQueries.isEmpty() || joinQuery.hasMergeNestedInJoin()) {
                return true;
            }
        }
        for (Query<?> mergeQuery : mergeQueries) {
            if (mergeQuery.hasMergeNestedInJoin()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns the string representation of the query.
     *
     * @return the string representation of the query
     */
    @Override
    public String toString() {
        return getSql();
    }

}
