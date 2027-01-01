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
		boolean foundKeyword = false;
		boolean foundSemicolon = false;
		int i = 0;
		while (i < sql.length()) {
			char c = sql.charAt(i);
			if (Character.isWhitespace(c)) {
				i++;
			} else if (sql.startsWith("--", i)) {
				int end = endOf("\n", sql, i);
				i = end == NOT_FOUND ? sql.length() : end;
			} else if (sql.startsWith("/*", i)) {
				i = endOf("*/", sql, i + 2);
			} else if (c == ';') {
				foundSemicolon = true;
				i++;
			} else if (foundSemicolon) {
				return false; // another statement
			} else if (isWordPart(c)) {
				int end = endOfWord(sql, i);
				String word = sql.substring(i, end).toUpperCase(ROOT);
				// SELECT ... INTO creates a table
				if (foundKeyword ? word.equals("INTO") : !KEYWORDS.contains(word)) {
					return false;
				}
				foundKeyword = true;
				boolean isEscapeString = word.equals("E") && sql.startsWith("'", end);
				i = isEscapeString ? endOfEscapeString(sql, end + 1) : end;
			} else if (!foundKeyword && c != '(') {
				return false;
			} else if (c == '\'' || c == '"') {
				// A doubled quote inside the text looks like the start of another text, which gives the same result
				i = endOf(String.valueOf(c), sql, i + 1);
			} else if (sql.startsWith("$$", i)) {
				i = endOf("$$", sql, i + 2);
			} else {
				i++;
			}
			if (i == NOT_FOUND) {
				return false;
			}
		}
		return foundKeyword;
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
		for (int i = from; i < sql.length(); i++) {
			char c = sql.charAt(i);
			if (c == '\\' || sql.startsWith("''", i)) {
				i++;
			} else if (c == '\'') {
				return i + 1;
			}
		}
		return NOT_FOUND;
	}

	private boolean isWordPart(char c) {
		return Character.isLetterOrDigit(c) || c == '_';
	}
}
