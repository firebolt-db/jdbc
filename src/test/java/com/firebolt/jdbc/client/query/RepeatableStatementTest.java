package com.firebolt.jdbc.client.query;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RepeatableStatementTest {

	@ParameterizedTest
	@ValueSource(strings = {
			"SELECT 1",
			"select 1",
			"SELECT(1)",
			"SELECT/**/1",
			"((SELECT 1) UNION ALL (SELECT 2))",
			" \n\t/* a */ -- b\n ( /* c */ SELECT 1)",
			"WITH x AS (SELECT 1) SELECT * FROM x",
			"SHOW TABLES",
			"DESCRIBE t",
			"EXISTS (SELECT 1)",
			"SET a=1",
			"USE DATABASE db",
			"SELECT 1;",
			"SELECT 1;;",
			"SELECT 1; -- INSERT INTO t VALUES (1)",
			"SELECT 1; /* ; INSERT */ ;",
			"SELECT '; INSERT INTO t VALUES (1)'",
			"SELECT 'it''s; INSERT'",
			"SELECT '\\', 'INTO'",
			"SELECT E'\\'; INSERT'",
			"SELECT e'a''\\'; INSERT'",
			"SELECT $$'; INSERT$$",
			"SELECT 1 AS \"; INSERT 'INTO'\"",
			"SELECT 1 -- it's; INSERT",
			"SELECT 1 /* it's; INSERT INTO */",
			"SELECT into_a, a_into, intoa FROM t"})
	void canBeRepeated(String sql) {
		assertTrue(RepeatableStatement.isRepeatable(sql));
	}

	@ParameterizedTest
	@ValueSource(strings = {
			"",
			"-- SELECT 1",
			"INSERT INTO t VALUES (1)",
			"INSERT INTO t SELECT 1",
			"(INSERT INTO t VALUES (1))",
			"EXPLAIN SELECT 1",
			"EXPLAIN (ANALYZE) INSERT INTO t VALUES (1)",
			"CALL p()",
			"BEGIN",
			"COMMIT",
			"ROLLBACK",
			"SELECTED",
			"SELECT_1",
			"/* SELECT */ DELETE FROM t",
			"-- SELECT\nDELETE FROM t",
			"SELECT 1; INSERT INTO t VALUES (1)",
			"SELECT 1;INSERT INTO t VALUES (1)",
			"SELECT 1; SELECT 2",
			"SELECT 1;\t/* a */ -- b\n DELETE FROM t",
			"SET a=1; DELETE FROM t",
			// Texts that hide the second statement if they are read in the wrong way
			"SELECT '\\'; DELETE FROM t -- '",
			"SELECT E'\\''; DELETE FROM t -- '",
			"SELECT $$it's$$; DELETE FROM t -- '",
			"SELECT 1 AS \"it's\"; DELETE FROM t -- '",
			"SELECT 1 AS \"a--b\"; DELETE FROM t",
			"SELECT 1 AS \"a/*b\"; DELETE FROM t -- */",
			"SELECT 1 /* a /* b */ ; DELETE FROM t -- */",
			// Not closed
			"SELECT 'a",
			"SELECT E'a\\'",
			"SELECT \"a",
			"SELECT $$a",
			"SELECT 1 /* a",
			// These create a table
			"SELECT 1 AS a INTO t",
			"SELECT 1 AS a into t",
			"WITH x AS (SELECT 1 AS a) SELECT a INTO t FROM x"})
	void cannotBeRepeated(String sql) {
		assertFalse(RepeatableStatement.isRepeatable(sql));
	}
}
