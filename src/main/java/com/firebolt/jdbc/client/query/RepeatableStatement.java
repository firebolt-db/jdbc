package com.firebolt.jdbc.client.query;

import java.util.Set;
import lombok.experimental.UtilityClass;

import static java.util.Locale.ROOT;

/**
 * Tells which SQL can be sent to the engine twice without doing any harm.
 */
@UtilityClass
class RepeatableStatement {

	// EXPLAIN is missing on purpose: EXPLAIN (ANALYZE) INSERT writes rows. So does CALL.
	private static final Set<String> KEYWORDS = Set.of("SELECT", "WITH", "SHOW", "DESCRIBE", "EXISTS", "SET", "USE");
	private static final int NOT_FOUND = -1;

	/**
	 * Returns true if the SQL is exactly one statement and that statement only reads data or changes a setting. If in
	 * doubt, for example because a quote is not closed, it returns false.
	 */
	boolean isRepeatable(String sql) {
		int start = skipBlanks(sql, 0);
		while (start != NOT_FOUND && sql.startsWith("(", start)) {
			start = skipBlanks(sql, start + 1);
		}
		if (start == NOT_FOUND) {
			return false;
		}
		int end = endOfWord(sql, start);
		return KEYWORDS.contains(sql.substring(start, end).toUpperCase(ROOT)) && isRestHarmless(sql, end);
	}

	/** Returns true if no other statement follows and there is no INTO, because SELECT ... INTO creates a table. */
	private boolean isRestHarmless(String sql, int from) {
		int i = skipBlanks(sql, from);
		while (i != NOT_FOUND && i < sql.length() && sql.charAt(i) != ';') {
			int end = endOfToken(sql, i);
			if (sql.substring(i, Math.max(i, end)).equalsIgnoreCase("INTO")) {
				return false;
			}
			i = end == NOT_FOUND ? NOT_FOUND : skipBlanks(sql, end);
		}
		while (i != NOT_FOUND && sql.startsWith(";", i)) {
			i = skipBlanks(sql, i + 1);
		}
		return i == sql.length();
	}

	/** Returns the index after all whitespace and comments, or NOT_FOUND if a comment is not closed. */
	private int skipBlanks(String sql, int from) {
		int i = from;
		while (i != NOT_FOUND && i < sql.length()) {
			if (Character.isWhitespace(sql.charAt(i))) {
				i++;
			} else if (sql.startsWith("--", i)) {
				int endOfLine = sql.indexOf('\n', i);
				i = endOfLine == NOT_FOUND ? sql.length() : endOfLine;
			} else if (sql.startsWith("/*", i)) {
				i = endOf("*/", sql, i + 2);
			} else {
				return i;
			}
		}
		return i;
	}

	/** Returns the index after the word, the quoted text or the single character, or NOT_FOUND if a quote is not closed. */
	private int endOfToken(String sql, int from) {
		char c = sql.charAt(from);
		if (sql.regionMatches(true, from, "E'", 0, 2)) {
			return endOfEscapeString(sql, from + 2);
		} else if (isWordPart(c)) {
			return endOfWord(sql, from);
		} else if (c == '\'' || c == '"') {
			// A doubled quote inside the text looks like the start of another text, which gives the same result
			return endOf(String.valueOf(c), sql, from + 1);
		}
		return sql.startsWith("$$", from) ? endOf("$$", sql, from + 2) : from + 1;
	}

	private int endOf(String terminator, String sql, int from) {
		int index = sql.indexOf(terminator, from);
		return index == NOT_FOUND ? NOT_FOUND : index + terminator.length();
	}

	private int endOfWord(String sql, int from) {
		int end = from;
		while (end < sql.length() && isWordPart(sql.charAt(end))) {
			end++;
		}
		return end;
	}

	/** In E'...', a backslash escapes the next character, which can be a quote. */
	private int endOfEscapeString(String sql, int from) {
		int i = from;
		while (i < sql.length()) {
			if (sql.charAt(i) == '\\' || sql.startsWith("''", i)) {
				i += 2;
			} else if (sql.charAt(i) == '\'') {
				return i + 1;
			} else {
				i++;
			}
		}
		return NOT_FOUND;
	}

	private boolean isWordPart(char c) {
		return Character.isLetterOrDigit(c) || c == '_';
	}
}
