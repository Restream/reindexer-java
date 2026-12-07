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

/**
 * Quotes a field name the same way the server prints it inside an arithmetic expression.
 */
final class SqlFieldName {

    private SqlFieldName() {
    }

    static String quoteIfNeeded(String name) {
        if (!needsQuotes(name)) {
            return name;
        }
        StringBuilder quoted = new StringBuilder(name.length() + 2);
        quoted.append('"');
        for (int i = 0; i < name.length(); i++) {
            appendEscaped(quoted, name.charAt(i));
        }
        quoted.append('"');
        return quoted.toString();
    }

    private static boolean needsQuotes(String name) {
        return isReserved(name) || !isUnquotedName(name);
    }

    private static boolean isReserved(String name) {
        return name.equalsIgnoreCase("true")
                || name.equalsIgnoreCase("false")
                || name.equalsIgnoreCase("null")
                || name.equalsIgnoreCase("not")
                || name.equalsIgnoreCase("select")
                || name.equalsIgnoreCase("equal_position");
    }

    private static boolean isUnquotedName(String name) {
        if (name.isEmpty()) {
            return false;
        }
        int[] openBrackets = new int[1];
        char previous = '\0';
        for (int i = 0; i < name.length(); i++) {
            char current = name.charAt(i);
            boolean allowed = i == 0 ? isNameStart(current) : isNameChar(current, previous, openBrackets);
            if (!allowed) {
                return false;
            }
            previous = current;
        }
        return true;
    }

    private static boolean isNameStart(char character) {
        return isAsciiLetter(character) || character == '_' || character == '#' || character == '@';
    }

    private static boolean isNameChar(char character, char previous, int[] openBrackets) {
        switch (character) {
            case '[':
                openBrackets[0]++;
                return true;
            case ']':
                openBrackets[0]--;
                return openBrackets[0] >= 0;
            case '*':
                return previous == '[';
            default:
                return isAsciiLetter(character) || isAsciiDigit(character) || character == '_'
                        || character == '#' || character == '@' || character == '.';
        }
    }

    private static boolean isAsciiLetter(char character) {
        return (character >= 'a' && character <= 'z') || (character >= 'A' && character <= 'Z');
    }

    private static boolean isAsciiDigit(char character) {
        return character >= '0' && character <= '9';
    }

    private static void appendEscaped(StringBuilder quoted, char character) {
        switch (character) {
            case '\0':
                quoted.append("\\0");
                break;
            case '\u0007':
                quoted.append("\\a");
                break;
            case '\b':
                quoted.append("\\b");
                break;
            case '\t':
                quoted.append("\\t");
                break;
            case '\n':
                quoted.append("\\n");
                break;
            case '\u000B':
                quoted.append("\\v");
                break;
            case '\f':
                quoted.append("\\f");
                break;
            case '\r':
                quoted.append("\\r");
                break;
            case '\u001B':
                quoted.append("\\e");
                break;
            case '\\':
                quoted.append("\\\\");
                break;
            case '"':
                quoted.append("\\\"");
                break;
            default:
                quoted.append(character);
                break;
        }
    }

}
