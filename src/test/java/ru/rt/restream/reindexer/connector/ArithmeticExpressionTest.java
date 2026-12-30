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
package ru.rt.restream.reindexer.connector;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import ru.rt.restream.reindexer.Namespace;
import ru.rt.restream.reindexer.NamespaceOptions;
import ru.rt.restream.reindexer.Query;
import ru.rt.restream.reindexer.annotations.Reindex;
import ru.rt.restream.reindexer.db.DbBaseTest;
import ru.rt.restream.reindexer.exceptions.ReindexerException;
import ru.rt.restream.reindexer.expression.Expression;
import ru.rt.restream.reindexer.expression.WhereExpression;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static ru.rt.restream.reindexer.Query.Condition.*;
import static ru.rt.restream.reindexer.expression.Expression.*;

/**
 * Arithmetic WHERE conditions shared by the builtin and cproto bindings.
 */
public abstract class ArithmeticExpressionTest extends DbBaseTest {

    @ParameterizedTest
    @MethodSource("comparisons")
    public void testArithmeticComparison(WhereExpression left, Query.Condition condition,
                                         WhereExpression right, Integer[] expectedIds) {
        Namespace<Item> ns = createItems();
        assertIds(ns.query().where(left, condition, right), expectedIds);
    }

    private static Stream<Arguments> comparisons() {
        return Stream.of(
                Arguments.of(arithmetic("price * 2"), EQ, values(60), new Integer[]{3}),
                Arguments.of(arithmetic("price * 2"), LT, values(60), new Integer[]{1, 2}),
                Arguments.of(arithmetic("price * 2"), LE, values(60), new Integer[]{1, 2, 3}),
                Arguments.of(arithmetic("price * 2"), GT, values(60), new Integer[]{4, 5}),
                Arguments.of(arithmetic("price * 2"), GE, values(60), new Integer[]{3, 4, 5}),
                Arguments.of(arithmetic("price * 2"), RANGE, values(40, 80), new Integer[]{2, 3, 4}),
                Arguments.of(arithmetic("price * 2"), SET, values(20, 100), new Integer[]{1, 5}),
                Arguments.of(arithmetic("id + 1"), EQ, field("price"), new Integer[]{}),
                Arguments.of(arithmetic("id * 10"), EQ, field("price"), new Integer[]{1, 2, 3, 4, 5}),
                Arguments.of(field("price"), LT, arithmetic("id + 30"), new Integer[]{1, 2, 3}),
                Arguments.of(values(60), LT, arithmetic("price * 2"), new Integer[]{4, 5}),
                Arguments.of(arithmetic("price - 10"), EQ, arithmetic("id * 5"), new Integer[]{2}),
                Arguments.of(arithmetic("price + id * 2"), EQ, values(36), new Integer[]{3}),
                Arguments.of(arithmetic("(price + id) * 2"), EQ, values(66), new Integer[]{3}),
                Arguments.of(arithmetic("-id + 2"), EQ, values(-1), new Integer[]{3}),
                Arguments.of(arithmetic("id / 2.0"), EQ, values(1.5), new Integer[]{3}),
                Arguments.of(arithmetic("flat_array_len(items) + 1"), EQ, values(4), new Integer[]{3}),
                Arguments.of(field("id"), EQ, arithmetic("flat_array_len(items)"), new Integer[]{1, 2, 3, 4, 5}),
                Arguments.of(arithmetic("flat_array_len(items)"), EQ, arithmetic("id + 0"), new Integer[]{1, 2, 3, 4, 5}),
                Arguments.of(arithmetic("now(msec) - id"), GT, values(0L), new Integer[]{1, 2, 3, 4, 5}),
                Arguments.of(field("price"), LT, arithmetic("now() - 60"), new Integer[]{1, 2, 3, 4, 5}),
                Arguments.of(arithmetic("price * 2"), LT, now(), new Integer[]{1, 2, 3, 4, 5}),
                Arguments.of(now(), GT, arithmetic("price * 2"), new Integer[]{1, 2, 3, 4, 5}),
                Arguments.of(now(), GT, field("price"), new Integer[]{1, 2, 3, 4, 5}),
                Arguments.of(flatArrayLength("items"), EQ, arithmetic("id"), new Integer[]{1, 2, 3, 4, 5}),
                Arguments.of(arithmetic("id"), EQ, flatArrayLength("items"), new Integer[]{1, 2, 3, 4, 5})
        );
    }

    @Test
    public void testArithmeticSubQueries() {
        Namespace<Item> ns = createItems();
        assertIds(ns.query().where(arithmetic("price * 2"), GT,
                subQuery(ns.query().aggregateMax("price"))), 3, 4, 5);
        assertIds(ns.query().where(subQuery(ns.query().aggregateMax("price")), GT,
                arithmetic("price * 2")), 1, 2);
        assertIds(ns.query().where(arithmetic("price * 2"), SET,
                subQuery(ns.query().select("price"))), 1, 2);
        assertIds(ns.query().where(subQuery(ns.query().select("price")), EQ,
                arithmetic("price * 2")), 1, 2);
    }

    @Test
    public void testArithmeticBooleanConditions() {
        Namespace<Item> ns = createItems();
        assertIds(ns.query()
                .openBracket()
                .where(arithmetic("price * 2"), LT, values(30))
                .or().where(arithmetic("id + 1"), EQ, values(5))
                .closeBracket()
                .not().where(arithmetic("price / 2"), EQ, values(5)), 4);
        assertIds(ns.query().where("id", EQ, 1)
                .or().where(arithmetic("price * 2"), GT, values(60))
                .where(arithmetic("id + 1"), LT, values(6)), 1, 4);
    }

    @Test
    public void testArithmeticUpdateAndDelete() {
        Namespace<Item> ns = createItems();
        ns.query().where(arithmetic("price * 2"), EQ, values(60))
                .setExpression("price", Expression.string("price + 1")).update();
        assertIds(ns.query().where("price", EQ, 31), 3);
        ns.query().where(arithmetic("id + 1"), GE, values(5)).delete();
        assertIds(ns.query(), 1, 2, 3);
    }

    @Test
    public void testNowOnTheLeftOfAField() {
        Namespace<Item> ns = createItems();
        Query<Item> query = ns.query().where(now(), GT, field("price"));
        assertEquals("SELECT * FROM arithmetic_items WHERE now(sec) > price", query.toString());
        assertIds(query, 1, 2, 3, 4, 5);
    }

    @Test
    public void testFlatArrayLengthBesideArithmeticQuotesSpecialFieldName() {
        Namespace<QuotedItem> ns = db.openNamespace("arithmetic_quoted", NamespaceOptions.defaultOptions(),
                QuotedItem.class);
        ns.insert(new QuotedItem(1, Arrays.asList(10, 20)));
        ns.insert(new QuotedItem(2, Collections.singletonList(10)));

        Query<QuotedItem> query = ns.query().where(flatArrayLength("true"), EQ, arithmetic("id + 1"));
        assertEquals("SELECT * FROM arithmetic_quoted WHERE flat_array_len(\"true\") = id + 1", query.toString());
        List<Integer> ids = query.sort("id", false).toList().stream()
                .map(QuotedItem::getId)
                .collect(Collectors.toList());
        assertEquals(Collections.singletonList(1), ids);

        Query<QuotedItem> reversed = ns.query().where(arithmetic("id + 1"), EQ, flatArrayLength("true"));
        assertEquals("SELECT * FROM arithmetic_quoted WHERE id + 1 = flat_array_len(\"true\")", reversed.toString());
        List<Integer> reversedIds = reversed.sort("id", false).toList().stream()
                .map(QuotedItem::getId)
                .collect(Collectors.toList());
        assertEquals(Collections.singletonList(1), reversedIds);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "price +", "serial() + 1"})
    public void testInvalidArithmeticIsRejectedByServer(String expression) {
        Namespace<Item> ns = createItems();
        Query<Item> query = ns.query().where(arithmetic(expression), EQ, values(0));
        assertThrows(ReindexerException.class, query::execute);
    }

    private Namespace<Item> createItems() {
        Namespace<Item> ns = db.openNamespace("arithmetic_items", NamespaceOptions.defaultOptions(), Item.class);
        for (int id = 1; id <= 5; id++) {
            ns.insert(new Item(id, id * 10, Collections.nCopies(id, id)));
        }
        return ns;
    }

    private void assertIds(Query<Item> query, Integer... expectedIds) {
        List<Integer> ids = query.sort("id", false).toList().stream().map(Item::getId).collect(Collectors.toList());
        assertEquals(Arrays.asList(expectedIds), ids);
    }

    @Getter
    @Setter
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Item {
        @Reindex(name = "id", isPrimaryKey = true)
        private int id;
        @Reindex(name = "price")
        private int price;
        @Reindex(name = "items")
        private List<Integer> items;
    }

    @Getter
    @Setter
    @NoArgsConstructor
    @AllArgsConstructor
    public static class QuotedItem {
        @Reindex(name = "id", isPrimaryKey = true)
        private int id;
        @Reindex(name = "true")
        private List<Integer> values;
    }
}
