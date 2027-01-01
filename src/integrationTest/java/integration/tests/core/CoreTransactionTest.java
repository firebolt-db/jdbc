package integration.tests.core;

import com.firebolt.jdbc.connection.FireboltConnection;
import com.firebolt.jdbc.exception.ExceptionType;
import com.firebolt.jdbc.exception.FireboltException;
import com.firebolt.jdbc.statement.preparedstatement.FireboltParquetStatement;
import com.firebolt.jdbc.testutils.TestTag;
import integration.ConnectionInfo;
import integration.IntegrationTest;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import static java.sql.Connection.TRANSACTION_NONE;
import static java.sql.Connection.TRANSACTION_READ_COMMITTED;
import static java.sql.Connection.TRANSACTION_READ_UNCOMMITTED;
import static java.sql.Connection.TRANSACTION_REPEATABLE_READ;
import static java.sql.Connection.TRANSACTION_SERIALIZABLE;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Transactions on a Firebolt Core connection, including uploads (FIR-55). {@code TransactionTest} covers what Core
 * shares with managed Firebolt; these tests cover "the batch": one upload and one plain INSERT into the first table and
 * one UPDATE of the second table, all in one transaction.
 * <p>
 * Both tables start with rows in them, and every check compares whole tables, so that "unchanged" also means that
 * nothing was lost.
 */
@Tag(TestTag.CORE)
class CoreTransactionTest extends IntegrationTest {

	private static final List<String> INITIAL_ITEMS = List.of("100:existing");
	private static final List<String> INITIAL_STATES = List.of("1:initial", "2:untouched");
	private static final List<String> ITEMS_AFTER_BATCH = List.of("1:Alice", "2:Bob", "3:Charlie", "50:inserted", "100:existing");
	private static final List<String> STATES_AFTER_BATCH = List.of("1:updated", "2:untouched");

	private String items;
	private String states;

	@TempDir
	Path tempDir;

	@BeforeEach
	void createTables() throws SQLException {
		String suffix = UUID.randomUUID().toString().replace("-", "");
		items = "core_tx_items_" + suffix;
		states = "core_tx_states_" + suffix;
		try (Connection connection = createConnection()) {
			execute(connection, String.format("CREATE TABLE %s (id LONG, name TEXT) PRIMARY INDEX id", items));
			execute(connection, String.format("CREATE TABLE %s (id LONG, name TEXT) PRIMARY INDEX id", states));
			execute(connection, String.format("INSERT INTO %s VALUES (100, 'existing')", items));
			execute(connection, String.format("INSERT INTO %s VALUES (1, 'initial'), (2, 'untouched')", states));
		}
	}

	@AfterEach
	void dropTables() throws SQLException {
		try (Connection connection = createConnection()) {
			execute(connection, "DROP TABLE IF EXISTS " + items);
			execute(connection, "DROP TABLE IF EXISTS " + states);
		}
	}

	/** T2 */
	@Test
	void openBatchIsInvisibleToOtherConnections() throws SQLException {
		try (Connection connection = createConnection()) {
			connection.setAutoCommit(false);
			sendBatch(connection, items, states);

			// the transaction sees its own changes, so the batch did run
			assertEquals(ITEMS_AFTER_BATCH, table(connection, items));
			assertEquals(STATES_AFTER_BATCH, table(connection, states));
			assertUnchanged();
		}
	}

	/** T2, after each statement and not only after the last one: an upload must not be saved by the statement after it. */
	@Test
	void everyStatementOfTheOpenBatchIsInvisibleToOtherConnections() throws SQLException {
		try (Connection connection = createConnection()) {
			connection.setAutoCommit(false);

			upload(connection, items);
			assertUnchanged();
			insert(connection, items);
			assertUnchanged();
			update(connection, states);
			assertUnchanged();
		}
	}

	/** T3 */
	@Test
	void rollbackUndoesTheBatch() throws SQLException {
		try (Connection connection = createConnection()) {
			connection.setAutoCommit(false);
			sendBatch(connection, items, states);
			connection.rollback();

			assertUnchanged();
		}
		assertUnchanged();
	}

	/** T4 */
	@Test
	void commitSavesTheBatch() throws SQLException {
		try (Connection connection = createConnection()) {
			connection.setAutoCommit(false);
			sendBatch(connection, items, states);
			connection.commit();

			assertBatchSaved();
		}
		assertBatchSaved();
	}

	/** T5 */
	@Test
	void closeUndoesTheBatch() throws SQLException {
		Connection connection = createConnection();
		try {
			connection.setAutoCommit(false);
			sendBatch(connection, items, states);
		} finally {
			connection.close();
		}

		assertTrue(connection.isClosed());
		assertUnchanged();
	}

	/** T6 */
	@Test
	void batchIsLostWhenTheJvmIsHaltedBeforeTheCommit() throws Exception {
		Path output = tempDir.resolve("child.log");
		Process child = new ProcessBuilder(
				Path.of(System.getProperty("java.home"), "bin", "java").toString(),
				"-cp", System.getProperty("java.class.path"),
				HaltedBeforeCommit.class.getName(),
				ConnectionInfo.getInstance().getDatabase(), items, states)
				.redirectErrorStream(true)
				.redirectOutput(output.toFile())
				.start();
		try {
			assertTrue(child.waitFor(2, TimeUnit.MINUTES), "The child JVM did not finish");
		} finally {
			child.destroyForcibly();
		}

		// Without these two checks the test would pass if the child failed before it changed anything
		String log = Files.readString(output);
		assertEquals(HaltedBeforeCommit.EXIT_CODE, child.exitValue(), log);
		assertTrue(log.contains(HaltedBeforeCommit.BATCH_SENT), log);

		assertUnchanged();
	}

	/** T7 */
	@Test
	void onlyOneOfTwoConflictingTransactionsIsSaved() throws Exception {
		try (Connection first = createConnection(); Connection second = createConnection()) {
			changeTheSameRow(first, 1, "first");
			changeTheSameRow(second, 2, "second");

			SQLException firstError = commitAndCatch(first);
			SQLException secondError = commitAndCatch(second);

			assertExactlyOneWon(firstError, secondError);
		}
	}

	/** T7, with both commits sent at the same time. */
	@Test
	void onlyOneOfTwoConflictingTransactionsIsSavedWhenTheyCommitAtTheSameTime() throws Exception {
		ExecutorService executor = Executors.newFixedThreadPool(2);
		try (Connection first = createConnection(); Connection second = createConnection()) {
			changeTheSameRow(first, 1, "first");
			changeTheSameRow(second, 2, "second");

			CyclicBarrier barrier = new CyclicBarrier(2);
			Future<SQLException> firstError = executor.submit(commitAfter(barrier, first));
			Future<SQLException> secondError = executor.submit(commitAfter(barrier, second));

			assertExactlyOneWon(firstError.get(1, TimeUnit.MINUTES), secondError.get(1, TimeUnit.MINUTES));
		} finally {
			executor.shutdownNow();
		}
	}

	/** T8 */
	@Test
	void loserOfAConflictCanRollBackAndUploadAgain() throws SQLException {
		try (Connection winner = createConnection(); Connection loser = createConnection()) {
			changeTheSameRow(winner, 1, "winner");
			changeTheSameRow(loser, 2, "loser");
			winner.commit();
			assertConflict(commitAndCatch(loser));

			loser.rollback();
			uploadOneRow(loser, 2);
			assertEquals(List.of("1:Alice", "100:existing"), rows(items), "The second upload must wait for the commit");
			loser.commit();

			assertEquals(List.of("1:Alice", "2:Bob", "100:existing"), rows(items));
			assertEquals(List.of("1:winner", "2:untouched"), rows(states));
		}
	}

	/** T9 */
	@Test
	void switchingToAutoCommitSavesTheBatchAndEveryLaterStatement() throws SQLException {
		try (Connection connection = createConnection()) {
			connection.setAutoCommit(false);
			sendBatch(connection, items, states);

			connection.setAutoCommit(true);
			assertTrue(connection.getAutoCommit());
			assertBatchSaved();

			execute(connection, String.format("INSERT INTO %s VALUES (60, 'later')", items));
			assertEquals(List.of("1:Alice", "2:Bob", "3:Charlie", "50:inserted", "60:later", "100:existing"), rows(items));
			assertEquals(STATES_AFTER_BATCH, rows(states));
		}
	}

	/** T10, for a statement of each kind in the batch. */
	@ParameterizedTest
	@EnumSource(FailingStatement.class)
	void connectionIsUsableAfterAFailedStatementAndRollback(FailingStatement failing) throws SQLException {
		try (Connection connection = createConnection()) {
			connection.setAutoCommit(false);
			sendBatch(connection, items, states);
			assertThrows(SQLException.class, () -> failing.run(connection, items));

			connection.rollback();
			assertUnchanged();

			execute(connection, String.format("INSERT INTO %s VALUES (70, 'after rollback')", items));
			assertUnchanged();
			connection.commit();

			assertEquals(List.of("70:after rollback", "100:existing"), rows(items));
			assertEquals(INITIAL_STATES, rows(states));
		}
	}

	/** T11 */
	@Test
	void autoCommitIsOnUntilItIsSwitchedOff() throws SQLException {
		try (Connection connection = createConnection()) {
			assertTrue(connection.getAutoCommit());
			connection.setAutoCommit(false);
			assertFalse(connection.getAutoCommit());
			connection.setAutoCommit(true);
			assertTrue(connection.getAutoCommit());
		}
	}

	/** T11 */
	@Test
	void autoCommitStaysOffAfterCommitAndRollback() throws SQLException {
		try (Connection connection = createConnection()) {
			connection.setAutoCommit(false);
			insert(connection, items);
			connection.commit();
			assertFalse(connection.getAutoCommit());
			insert(connection, items);
			connection.rollback();
			assertFalse(connection.getAutoCommit());
		}
	}

	/** T11 */
	@Test
	void transactionIsolationIsRepeatableRead() throws SQLException {
		try (Connection connection = createConnection()) {
			assertEquals(TRANSACTION_REPEATABLE_READ, connection.getTransactionIsolation());
			connection.setTransactionIsolation(TRANSACTION_REPEATABLE_READ);
			assertEquals(TRANSACTION_REPEATABLE_READ, connection.getTransactionIsolation());
		}
	}

	/** T11 */
	@ParameterizedTest
	@ValueSource(ints = {TRANSACTION_NONE, TRANSACTION_READ_UNCOMMITTED, TRANSACTION_READ_COMMITTED, TRANSACTION_SERIALIZABLE})
	void otherTransactionIsolationLevelsAreNotSupported(int level) throws SQLException {
		try (Connection connection = createConnection()) {
			assertThrows(SQLFeatureNotSupportedException.class, () -> connection.setTransactionIsolation(level));
			assertEquals(TRANSACTION_REPEATABLE_READ, connection.getTransactionIsolation());
		}
	}

	/** B1: commit() and rollback() throw when auto-commit is on. */
	@Test
	void commitAndRollbackThrowWhenAutoCommitIsOn() throws SQLException {
		try (Connection connection = createConnection()) {
			execute(connection, String.format("INSERT INTO %s VALUES (50, 'inserted')", items));

			assertThrows(SQLException.class, connection::commit);
			assertThrows(SQLException.class, connection::rollback);

			assertEquals(List.of("50:inserted", "100:existing"), rows(items));
		}
	}

	/** B1: commit() and rollback() throw when no transaction is open, which is the case until the next statement. */
	@Test
	void commitAndRollbackThrowWhenNoTransactionIsOpen() throws SQLException {
		try (Connection connection = createConnection()) {
			connection.setAutoCommit(false);
			assertThrows(SQLException.class, connection::commit, "before the first statement");
			assertThrows(SQLException.class, connection::rollback, "before the first statement");

			insert(connection, items);
			connection.commit();
			assertThrows(SQLException.class, connection::commit, "after commit()");
			assertThrows(SQLException.class, connection::rollback, "after commit()");

			update(connection, states);
			connection.rollback();
			assertThrows(SQLException.class, connection::commit, "after rollback()");
			assertThrows(SQLException.class, connection::rollback, "after rollback()");

			assertDoesNotThrow(() -> connection.setAutoCommit(true), "there is nothing to commit");
			assertEquals(List.of("50:inserted", "100:existing"), rows(items));
			assertEquals(INITIAL_STATES, rows(states));
		}
	}

	/**
	 * B1 and B2 at scale: one transaction with 98 uploads and inserts and a statement that writes a million rows. The
	 * engine allows at most 100 statements in a transaction (measured on 4.31 and 5.0).
	 */
	@Test
	void largeTransactionIsSavedAsAWhole() throws SQLException {
		int pairs = 49;
		int generated = 1_000_000;
		try (Connection connection = createConnection()) {
			connection.setAutoCommit(false);

			fill(connection, pairs, generated);
			assertEquals("1:0:0:0", summary(), "Nothing may be visible before the rollback");
			connection.rollback();
			assertEquals("1:0:0:0", summary(), "Nothing may be saved by the rollback");

			fill(connection, pairs, generated);
			assertEquals("1:0:0:0", summary(), "Nothing may be visible before the commit");
			connection.commit();
		}
		long total = 1 + 3L * pairs + pairs + generated; // the initial row, 3 per upload, 1 per insert, the generated ones
		assertEquals(total + ":" + generated + ":" + pairs + ":" + pairs, summary());
	}

	/** All rows, distinct generated rows, uploads and inserts that another connection sees: too many rows to list. */
	private String summary() throws SQLException {
		try (Connection connection = createConnection()) {
			return query(connection, String.format("SELECT count(*), count(DISTINCT CASE WHEN name = 'generated' THEN id END), "
					+ "coalesce(sum(CASE WHEN name = 'Charlie' THEN 1 ELSE 0 END), 0), "
					+ "coalesce(sum(CASE WHEN name = 'inserted' THEN 1 ELSE 0 END), 0) FROM %s", items)).get(0);
		}
	}

	private void fill(Connection connection, int pairs, int generated) throws SQLException {
		for (int i = 0; i < pairs; i++) {
			upload(connection, items);
			insert(connection, items);
		}
		execute(connection, String.format("INSERT INTO %s SELECT n, 'generated' FROM generate_series(1, %d) AS g(n)", items, generated));
	}

	private enum FailingStatement {
		PLAIN {
			@Override
			void run(Connection connection, String items) throws SQLException {
				execute(connection, String.format("INSERT INTO %s SELECT id, name FROM %s_missing", items, items));
			}
		},
		UPLOAD {
			@Override
			void run(Connection connection, String items) throws SQLException {
				upload(connection, String.format("INSERT INTO %s SELECT id, name FROM read_parquet('upload://file1')", items),
						"not a parquet file".getBytes(StandardCharsets.UTF_8));
			}
		};

		abstract void run(Connection connection, String items) throws SQLException;
	}

	/** Sends the batch and halts the JVM, as a crash would: no commit(), no close(), no shutdown hooks. */
	static class HaltedBeforeCommit {
		static final int EXIT_CODE = 42;
		static final String BATCH_SENT = "The batch was sent and is visible in its own transaction";

		public static void main(String[] args) throws SQLException {
			String url = FireboltCoreConnectionInfo.builder()
					.url("http://localhost:3473")
					.database(Optional.of(args[0]))
					.build().toJdbcUrl();
			Connection connection = DriverManager.getConnection(url);
			connection.setAutoCommit(false);
			sendBatch(connection, args[1], args[2]);
			if (ITEMS_AFTER_BATCH.equals(table(connection, args[1])) && STATES_AFTER_BATCH.equals(table(connection, args[2]))) {
				System.out.println(BATCH_SENT);
				System.out.flush();
			}
			Runtime.getRuntime().halt(EXIT_CODE);
		}
	}

	private static void sendBatch(Connection connection, String items, String states) throws SQLException {
		upload(connection, items);
		insert(connection, items);
		update(connection, states);
	}

	private static void upload(Connection connection, String items) throws SQLException {
		upload(connection, String.format("INSERT INTO %s SELECT id, name FROM read_parquet('upload://file1')", items), parquetFile());
	}

	private static void upload(Connection connection, String sql, byte[] file) throws SQLException {
		try (FireboltParquetStatement statement = connection.unwrap(FireboltConnection.class).createParquetStatement()) {
			statement.executeUpdate(sql, Map.of("file1", file));
		}
	}

	private static void insert(Connection connection, String items) throws SQLException {
		execute(connection, String.format("INSERT INTO %s VALUES (50, 'inserted')", items));
	}

	private static void update(Connection connection, String states) throws SQLException {
		execute(connection, String.format("UPDATE %s SET name = 'updated' WHERE id = 1", states));
	}

	/** Uploads one row of the file: 1 is Alice and 2 is Bob, so the uploads of two connections can be told apart. */
	private void uploadOneRow(Connection connection, int id) throws SQLException {
		upload(connection, String.format("INSERT INTO %s SELECT id, name FROM read_parquet('upload://file1') WHERE id = %d", items, id), parquetFile());
	}

	/** Uploads one row and updates the row that the other transaction updates too, without committing. */
	private void changeTheSameRow(Connection connection, int uploadedId, String name) throws SQLException {
		connection.setAutoCommit(false);
		uploadOneRow(connection, uploadedId);
		execute(connection, String.format("UPDATE %s SET name = '%s' WHERE id = 1", states, name));
	}

	private static SQLException commitAndCatch(Connection connection) {
		try {
			connection.commit();
			return null;
		} catch (SQLException e) {
			return e;
		}
	}

	private static Callable<SQLException> commitAfter(CyclicBarrier barrier, Connection connection) {
		return () -> {
			barrier.await(1, TimeUnit.MINUTES);
			return commitAndCatch(connection);
		};
	}

	/** The first connection uploaded Alice and the second one Bob; the error of the one that won is null. */
	private void assertExactlyOneWon(SQLException firstError, SQLException secondError) throws SQLException {
		assertTrue(firstError == null ^ secondError == null,
				() -> "Exactly one commit should fail, but the errors are: " + firstError + " and " + secondError);
		boolean firstWon = firstError == null;
		assertConflict(firstWon ? secondError : firstError);
		assertEquals(List.of(firstWon ? "1:Alice" : "2:Bob", "100:existing"), rows(items));
		assertEquals(List.of(firstWon ? "1:first" : "1:second", "2:untouched"), rows(states));
	}

	private static void assertConflict(SQLException error) {
		assertNotNull(error, "The commit should have failed with a conflict");
		assertEquals(ExceptionType.CONFLICT, assertInstanceOf(FireboltException.class, error).getType());
	}

	private void assertUnchanged() throws SQLException {
		assertEquals(INITIAL_ITEMS, rows(items));
		assertEquals(INITIAL_STATES, rows(states));
	}

	private void assertBatchSaved() throws SQLException {
		assertEquals(ITEMS_AFTER_BATCH, rows(items));
		assertEquals(STATES_AFTER_BATCH, rows(states));
	}

	/** The content of a table as another connection sees it. */
	private List<String> rows(String table) throws SQLException {
		try (Connection connection = createConnection()) {
			return table(connection, table);
		}
	}

	private static List<String> table(Connection connection, String table) throws SQLException {
		return query(connection, String.format("SELECT id, name FROM %s ORDER BY id, name", table));
	}

	private static List<String> query(Connection connection, String sql) throws SQLException {
		try (Statement statement = connection.createStatement(); ResultSet rs = statement.executeQuery(sql)) {
			int columns = rs.getMetaData().getColumnCount();
			List<String> rows = new ArrayList<>();
			while (rs.next()) {
				List<String> row = new ArrayList<>();
				for (int i = 1; i <= columns; i++) {
					row.add(rs.getString(i));
				}
				rows.add(String.join(":", row));
			}
			return rows;
		}
	}

	private static void execute(Connection connection, String sql) throws SQLException {
		try (Statement statement = connection.createStatement()) {
			statement.execute(sql);
		}
	}

	private static byte[] parquetFile() {
		try (InputStream is = CoreTransactionTest.class.getResourceAsStream("/parquet/id_name_test.parquet")) {
			assertNotNull(is, "Parquet file not found in resources: /parquet/id_name_test.parquet");
			return is.readAllBytes();
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		}
	}
}
