package integration.tests;

import com.firebolt.jdbc.exception.ExceptionType;
import com.firebolt.jdbc.exception.FireboltException;
import com.firebolt.jdbc.testutils.TestTag;
import integration.IntegrationTest;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;
import lombok.CustomLog;
import org.junit.Assert;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@CustomLog
@Tag(TestTag.V2)
@Tag(TestTag.CORE)
class TransactionTest extends IntegrationTest {

	@BeforeAll
	void beforeAll() {
		executeStatementFromFile("/statements/transaction/ddl.sql");
	}

	@AfterAll
	void afterAll() {
		executeStatementFromFile("/statements/transaction/cleanup.sql");
	}

	@Test
	void shouldNotStartTransactionIfAutoCommitIsTrue() throws SQLException {
		try (Connection connection = createConnection();
			 Statement statement = connection.createStatement()) {
			connection.setAutoCommit(true); //no-op, but ensures auto-commit is true
			statement.execute("BEGIN TRANSACTION;");
			statement.execute("INSERT INTO transaction_test VALUES (2, 'test')");

			checkRecordCountByIdInAnotherTransaction(2, 1, "Data should be visible because auto-commit is true");
			Properties fireboltProperties = connection.getClientInfo();
			assertNull(fireboltProperties.get("transaction_id"));
			SQLException exception = assertThrows(SQLException.class, () -> statement.execute("ROLLBACK;"));
			assertTrue(exception.getMessage().contains("Cannot ROLLBACK transaction: no transaction is in progress"));

			checkRecordCountByIdInAnotherTransaction(2, 1, "Data should still be visible after rollback attempt");

			fireboltProperties = connection.getClientInfo();
			assertNull(fireboltProperties.get("transaction_id"));
		}
	}

	@Test
	void shouldCommitTransactionWhenSwitchingToAutoCommit() throws SQLException {
		try (Connection connection = createConnection();
			 Statement statement = connection.createStatement()) {
			
			connection.setAutoCommit(false);

			statement.execute("INSERT INTO transaction_test VALUES (3, 'test')");

			checkRecordCountByIdInAnotherTransaction(3, 0, "Data should not be visible before commit");

			Properties properties = connection.getClientInfo();
			assertNotNull(properties.get("transaction_id"));
			
			connection.setAutoCommit(true);

			checkRecordCountByIdInAnotherTransaction(3, 1, "Data should be visible after commit");

			properties = connection.getClientInfo();
			assertNull(properties.get("transaction_id"));
		}
	}

	@Test
	void shouldHandleSequentialTransactions() throws SQLException {
		try (Connection connection = createConnection();
			 Statement statement = connection.createStatement()) {
			
			connection.setAutoCommit(false);


			// First transaction
			statement.execute("INSERT INTO transaction_test VALUES (4, 'test')");
			checkRecordCountByIdInAnotherTransaction(4, 0, "Data should not be visible before commit");
			connection.commit();

			checkRecordCountByIdInAnotherTransaction(4, 1, "Data should be visible after commit");

			// Second transaction
			statement.execute("INSERT INTO transaction_test VALUES (5, 'test')");
			checkRecordCountByIdInAnotherTransaction(5, 0, "Data should not be visible before commit");
			connection.commit();

			checkRecordCountByIdInAnotherTransaction(4, 1, "Data should be visible after commit");
			checkRecordCountByIdInAnotherTransaction(5, 1, "Data should be visible after commit");

			// Should be successful without errors
            assertFalse(connection.getAutoCommit());
		}
	}

	@Test
	void shouldRollbackTransactionSuccessfully() throws SQLException {
		try (Connection connection = createConnection();
			 Statement statement = connection.createStatement()) {
			
			connection.setAutoCommit(false);
			
			// Start transaction
			statement.execute("INSERT INTO transaction_test VALUES (6, 'test')");

			Properties properties = connection.getClientInfo();
			assertNotNull(properties.get("transaction_id"));

			checkRecordCountByIdInAnotherTransaction(6, 0, "Data should not be visible before commit");

			// Rollback
			connection.rollback();

			checkRecordCountByIdInAnotherTransaction(6, 0, "Data should not be visible after rollback");

			properties = connection.getClientInfo();
			assertNull(properties.get("transaction_id"));
		}
	}

	@Test
	void shouldWorkWithPreparedStatements() throws SQLException {
		try (Connection connection = createConnection();
			 PreparedStatement ps = connection.prepareStatement("INSERT INTO transaction_test VALUES (?, 'test')")) {
			
			connection.setAutoCommit(false);
			
			ps.setInt(1, 7);
			ps.executeUpdate();

			checkRecordCountByIdInAnotherTransaction(7, 0, "Data should not be visible before commit");

			connection.commit();
			checkRecordCountByIdInAnotherTransaction(7, 1, "Data should be visible after commit");
		}
	}

	@Test
	void shouldNotCommitTransactionWhenCommitWasManuallyExecuted() throws SQLException {
		try (Connection connection = createConnection();
			 Statement statement = connection.createStatement()) {
			connection.setAutoCommit(false);

			statement.execute("INSERT INTO transaction_test VALUES (8, 'test')");
			try (ResultSet resultSet = statement.executeQuery("SELECT count(*) FROM transaction_test where id = 8")) {
				resultSet.next();
				assertEquals(1, resultSet.getInt(1), "Data should be visible inside the transaction");
			}
			statement.execute("COMMIT");
			checkRecordCountByIdInAnotherTransaction(8, 1, "Data should be visible after commit");

			SQLException exception = assertThrows(SQLException.class, connection::commit);
			assertTrue(exception.getMessage().contains("Could not commit the transaction"));
			assertNotNull(exception.getCause());
			assertTrue(exception.getCause().getMessage().contains("cannot COMMIT transaction: no transaction is in progress"));
		}

		checkRecordCountByIdInAnotherTransaction(8, 1, "Data should be visible after commit");
	}

	@Test
	void shouldNotCommitTransactionWhenConnectionClosesOnAutoCommitFalse() throws SQLException {
		try (Connection connection = createConnection();
			 Statement statement = connection.createStatement()) {

			connection.setAutoCommit(false);

			statement.execute("INSERT INTO transaction_test VALUES (9, 'test')");
			checkRecordCountByIdInAnotherTransaction(9, 0, "Data should not be visible before commit");
		}

		checkRecordCountByIdInAnotherTransaction(9, 0, "Data should not be visible before commit");
	}

	@Test
	void shouldThrowExceptionWhenStartingTransactionDuringTransaction() throws SQLException {
		try (Connection connection = createConnection();
			 Statement statement = connection.createStatement()) {

			connection.setAutoCommit(false);

			Properties properties = connection.getClientInfo();
			assertNull(properties.get("transaction_id"));
			SQLException exception = assertThrows(SQLException.class, () -> statement.execute("BEGIN TRANSACTION;"));
			assertTrue(exception.getMessage().contains("cannot BEGIN transaction: a transaction is already in progress"));
		}
	}

	@Test
	void shouldNotRollbackTransactionWhenRollbackWasManuallyExecuted() throws SQLException {
		try (Connection connection = createConnection();
			 Statement statement = connection.createStatement()) {
			connection.setAutoCommit(false);

			statement.execute("INSERT INTO transaction_test VALUES (10, 'test')");
			try (ResultSet resultSet = statement.executeQuery("SELECT count(*) FROM transaction_test where id = 10")) {
				resultSet.next();
				assertEquals(1, resultSet.getInt(1), "Data should be visible inside the transaction");
			}
			statement.execute("ROLLBACK");
			checkRecordCountByIdInAnotherTransaction(10, 0, "Data should be not visible after rollback");

			SQLException exception = assertThrows(SQLException.class, connection::rollback);
			assertTrue(exception.getMessage().contains("Could not rollback the transaction"));
			assertNotNull(exception.getCause());
			assertTrue(exception.getCause().getMessage().contains("Cannot ROLLBACK transaction: no transaction is in progress"));
		}

		checkRecordCountByIdInAnotherTransaction(10, 0, "Data should not be visible after rollback");
	}

	@Test
	void shouldThrowExceptionWhenCommitingWithNoTransaction() throws SQLException {
		try (Connection connection = createConnection();
			 Statement statement = connection.createStatement()) {
			Properties properties = connection.getClientInfo();
			assertNull(properties.get("transaction_id"));

			SQLException exception = assertThrows(SQLException.class, () -> statement.execute("COMMIT;"));
			assertTrue(exception.getMessage().contains("cannot COMMIT transaction: no transaction is in progress"));
		}
	}

	@Test
	void shouldThrowExceptionWhenRollbackWithNoTransaction() throws SQLException {
		try (Connection connection = createConnection();
			 Statement statement = connection.createStatement()) {
			Properties properties = connection.getClientInfo();
			assertNull(properties.get("transaction_id"));

			SQLException exception = assertThrows(SQLException.class, () -> statement.execute("ROLLBACK;"));
			assertTrue(exception.getMessage().contains("Cannot ROLLBACK transaction: no transaction is in progress"));
		}
	}

	@Test
	void shouldNotCommitOnSetStatement() throws SQLException {
		try (Connection connection = createConnection();
			 Statement statement = connection.createStatement()) {

			connection.setAutoCommit(false);

			statement.execute("INSERT INTO transaction_test VALUES (11, 'test')");
			checkRecordCountByIdInAnotherTransaction(11, 0, "Data should not be visible before commit");

			statement.execute("SET timezone='Europe/Berlin'");
			checkRecordCountByIdInAnotherTransaction(11, 0, "Data should not be visible before commit");

			Properties properties = connection.getClientInfo();
			assertNotNull(properties.get("transaction_id"));

			connection.commit();

			checkRecordCountByIdInAnotherTransaction(11, 1, "Data should be visible after commit");

			properties = connection.getClientInfo();
			assertNull(properties.get("transaction_id"));
		}
	}

	@Test
	void shouldCommitTableCreationAndDataInsertion() throws SQLException {
		String tableName = "transaction_commit_test";
		
		try (Connection connection = createConnection()) {
			try (Statement statement = connection.createStatement()) {
				statement.execute("DROP TABLE IF EXISTS " + tableName);
			}
			
			connection.setAutoCommit(false);
			
			String createTableSQL = String.format("CREATE TABLE %s (id INT, name TEXT) PRIMARY INDEX id", tableName);
			String insertSQL = String.format("INSERT INTO %s (id, name) VALUES (0, 'some_text')", tableName);
			String checkTableSQL = String.format("SELECT COUNT(*) FROM information_schema.tables WHERE table_name = '%s'", tableName);
			String selectSQL = String.format("SELECT * FROM %s", tableName);
			
			try (Statement txStatement = connection.createStatement()) {
				txStatement.execute(createTableSQL);
				txStatement.execute(insertSQL);
			}
			
			try (Connection checkConnection = createConnection();
				 Statement checkStatement = checkConnection.createStatement();
				 ResultSet rs = checkStatement.executeQuery(checkTableSQL)) {
				
				assertTrue(rs.next());
				int count = rs.getInt(1);
				assertEquals(0, count, "Table transaction_commit_test already exists, but it shouldn't");
			}
			
			connection.commit();
			
			try (Statement statement = connection.createStatement();
				 ResultSet rs = statement.executeQuery(selectSQL)) {
				
				assertTrue(rs.next());
				int id = rs.getInt("id");
				String name = rs.getString("name");
				
				assertEquals(0, id, "id is not equal");
				assertEquals("some_text", name, "name is not equal");

                assertFalse(rs.next(), "Next() returned true when it shouldn't");
			}
		}
	}

	@Test
	void shouldRollbackTableCreationAndDataInsertion() throws SQLException {
		String tableName = "transaction_rollback_test";

		try (Connection connection = createConnection()) {
			try (Statement statement = connection.createStatement()) {
				statement.execute("DROP TABLE IF EXISTS " + tableName);
			}

			connection.setAutoCommit(false);

			String createTableSQL = String.format("CREATE TABLE %s (id INT, name TEXT) PRIMARY INDEX id", tableName);
			String insertSQL = String.format("INSERT INTO %s (id, name) VALUES (0, 'some_text')", tableName);
			String checkTableSQL = String.format("SELECT COUNT(*) FROM information_schema.tables WHERE table_name = '%s'", tableName);

			try (Statement txStatement = connection.createStatement()) {
				txStatement.execute(createTableSQL);
				txStatement.execute(insertSQL);
			}

			try (Connection checkConnection = createConnection();
				 Statement checkStatement = checkConnection.createStatement();
				 ResultSet rs = checkStatement.executeQuery(checkTableSQL)) {

				assertTrue(rs.next());
				int count = rs.getInt(1);
				assertEquals(0, count, "Table transaction_rollback_test already exists, but it shouldn't");
			}

			connection.rollback();

			try (Statement statement = connection.createStatement();
				 ResultSet rs = statement.executeQuery(checkTableSQL)) {

				assertTrue(rs.next());
				int count = rs.getInt(1);
				assertEquals(0, count, "Table transaction_rollback_test exists, but it shouldn't");
			}
		}
	}

	@Test
	void whenCommitFailsTheNextRunOnTheSameTransactionWillFailIfRollbackIsNotExecuted() throws SQLException {
		String tableName = "failed_commit_without_rollback";
		String dropTableSQL = String.format("DROP TABLE IF EXISTS %s", tableName);
		String createTableSQL = String.format("CREATE TABLE IF NOT EXISTS %s (id INT, name TEXT) PRIMARY INDEX id", tableName);
		String insertSQL = String.format("INSERT INTO %s (id, name) VALUES (?, ?)", tableName);
		String updateSQL = String.format("UPDATE %s SET name = ? where id = ?", tableName);
		String selectSQL = String.format("SELECT * FROM %s ORDER BY id", tableName);

		try (Connection conn = createConnection(); PreparedStatement preparedStatement=conn.prepareStatement(insertSQL); Statement statement = conn.createStatement()) {
			// create initial table
			statement.execute(dropTableSQL);
			statement.execute(createTableSQL);

			// insert one row
			preparedStatement.setInt(1, 1);
			preparedStatement.setString(2, "initial name");
			preparedStatement.execute();

			ResultSet resultSet = statement.executeQuery(selectSQL);
			assertTrue(resultSet.next());
			assertEquals(1, resultSet.getInt("id"));
			assertEquals("initial name", resultSet.getString("name"));
			assertTrue(!resultSet.next());
		}

		try (Connection tx1 = createConnection();
			 Connection tx2 = createConnection()) {

			tx1.setAutoCommit(false);
			tx2.setAutoCommit(false);

			try (PreparedStatement ps1 = tx1.prepareStatement(updateSQL)) {
				ps1.setString(1, "first transaction");
				ps1.setInt(2, 1);
				ps1.executeUpdate();
			}

			try (PreparedStatement ps2 = tx2.prepareStatement(updateSQL)) {
				ps2.setString(1, "second transaction");
				ps2.setInt(2, 1);
				ps2.executeUpdate();
			}

			// this should succeed
			tx1.commit();

			// this should fail
			try {
				tx2.commit();
				Assert.fail("should not be able to commit the second transaction");
			} catch (SQLException e) {
				FireboltException fireboltException = (FireboltException) e;
				assertEquals(ExceptionType.CONFLICT, fireboltException.getType());

				assertTrue(e.getCause().getMessage().contains("Failed to commit transaction, error: 'detected 1 conflicts with 1 transactions on transaction commit'"));
				// try to execute another insert on a failed transaction
				try (PreparedStatement preparedStatement = tx2.prepareStatement(insertSQL)) {
					preparedStatement.setInt(1, 2);
					preparedStatement.setString(2, "new record");

					try {
						preparedStatement.execute();
						Assertions.fail("Should not be able to execute another statement on a failed transaction");
					} catch (SQLException exception) {
						assertTrue(exception.getMessage().contains("current transaction is aborted, commands will be ignored until execution of ROLLBACK or COMMIT"));
					}
				}
			}

		}

		// should only have one row with the values from the first transaction
		try (Connection connection = createConnection();
			 Statement statement = connection.createStatement();
			 ResultSet rs = statement.executeQuery(selectSQL)) {

			assertTrue(rs.next());
			assertEquals(1, rs.getInt("id"), "id is not equal after commit");
			assertEquals("first transaction", rs.getString("name"), "name is not equal after commit");

			assertFalse(rs.next());
		}
	}

	@Test
	void canExecuteRollbackOnAFailedTransaction() throws SQLException {
		String tableName = "execute_rollback_on_failed_transaction";
		String dropTableSQL = String.format("DROP TABLE IF EXISTS %s", tableName);
		String createTableSQL = String.format("CREATE TABLE IF NOT EXISTS %s (id INT, name TEXT) PRIMARY INDEX id", tableName);
		String insertSQL = String.format("INSERT INTO %s (id, name) VALUES (?, ?)", tableName);
		String updateSQL = String.format("UPDATE %s SET name = ? where id = ?", tableName);
		String selectSQL = String.format("SELECT * FROM %s ORDER BY id", tableName);

		try (Connection conn = createConnection(); PreparedStatement preparedStatement=conn.prepareStatement(insertSQL); Statement statement = conn.createStatement()) {
			// create initial table
			statement.execute(dropTableSQL);
			statement.execute(createTableSQL);

			// insert one row
			preparedStatement.setInt(1, 1);
			preparedStatement.setString(2, "initial name");
			preparedStatement.execute();

			ResultSet resultSet = statement.executeQuery(selectSQL);
			assertTrue(resultSet.next());
			assertEquals(1, resultSet.getInt("id"));
			assertEquals("initial name", resultSet.getString("name"));
			assertTrue(!resultSet.next());
		}

		try (Connection tx1 = createConnection();
			 Connection tx2 = createConnection()) {

			tx1.setAutoCommit(false);
			tx2.setAutoCommit(false);

			try (PreparedStatement ps1 = tx1.prepareStatement(updateSQL)) {
				ps1.setString(1, "first transaction");
				ps1.setInt(2, 1);
				ps1.executeUpdate();
			}

			try (PreparedStatement ps2 = tx2.prepareStatement(updateSQL)) {
				ps2.setString(1, "second transaction");
				ps2.setInt(2, 1);
				ps2.executeUpdate();
			}

			// this should succeed
			tx1.commit();

			// this should fail
			try {
				tx2.commit();
				Assert.fail("should not be able to commit the second transaction");
			} catch (SQLException e) {
				FireboltException fireboltException = (FireboltException) e;
				assertEquals(ExceptionType.CONFLICT, fireboltException.getType());
				assertTrue(e.getCause().getMessage().contains("Failed to commit transaction, error: 'detected 1 conflicts with 1 transactions on transaction commit'"));

				// should be able to execute rollback
				tx2.rollback();
			}

		}

		// should only have one row with the values from the first transaction
		try (Connection connection = createConnection();
			 Statement statement = connection.createStatement();
			 ResultSet rs = statement.executeQuery(selectSQL)) {

			assertTrue(rs.next());
			assertEquals(1, rs.getInt("id"), "id is not equal after commit");
			assertEquals("first transaction", rs.getString("name"), "name is not equal after commit");

			assertFalse(rs.next());
		}
	}


	@Test
	void shouldParallelTransactions() throws SQLException {
		String tableName = "parallel_transactions_test";
		String dropTableSQL = String.format("DROP TABLE IF EXISTS %s", tableName);
		String createTableSQL = String.format("CREATE TABLE IF NOT EXISTS %s (id INT, name TEXT) PRIMARY INDEX id", tableName);
		String insertSQL = String.format("INSERT INTO %s (id, name) VALUES (?, ?)", tableName);
		String selectSQL = String.format("SELECT * FROM %s ORDER BY id", tableName);

		String firstName = "first";
		String secondName = "second";

		try (Connection tx1 = createConnection();
			 Connection tx2 = createConnection()) {

			try (Statement statement = tx1.createStatement()) {
				statement.execute(dropTableSQL);
				statement.execute(createTableSQL);
			}

			tx1.setAutoCommit(false);
			tx2.setAutoCommit(false);

			try (PreparedStatement ps1 = tx1.prepareStatement(insertSQL)) {
				ps1.setInt(1, 1);
				ps1.setString(2, firstName);
				ps1.executeUpdate();
			}

			try (PreparedStatement ps2 = tx2.prepareStatement(insertSQL)) {
				ps2.setInt(1, 2);
				ps2.setString(2, secondName);
				ps2.executeUpdate();
			}

			validateSingleResult(tx1, selectSQL, 1, firstName);
			validateSingleResult(tx2, selectSQL, 2, secondName);

			tx1.commit();
			tx2.commit();
		}

		try (Connection connection = createConnection();
			 Statement statement = connection.createStatement();
			 ResultSet rs = statement.executeQuery(selectSQL)) {

			assertTrue(rs.next());
			int id = rs.getInt("id");
			String name = rs.getString("name");
			assertEquals(1, id, "id1 is not equal after commit");
			assertEquals(firstName, name, "name1 is not equal after commit");

			assertTrue(rs.next());
			id = rs.getInt("id");
			name = rs.getString("name");
			assertEquals(2, id, "id2 is not equal after commit");
			assertEquals(secondName, name, "name2 is not equal after commit");

			assertFalse(rs.next(), "Next() returned true when it shouldn't after commit");
		}
	}

	private void validateSingleResult(Connection connection, String selectSQL, int expectedId, String expectedName) throws SQLException {
		try (Statement statement = connection.createStatement();
			 ResultSet rs = statement.executeQuery(selectSQL)) {
			
			assertTrue(rs.next());
			int id = rs.getInt("id");
			String name = rs.getString("name");
			assertEquals(expectedId, id);
			assertEquals(expectedName, name);
			assertTrue(!rs.next());
		}
	}

	private void checkRecordCountByIdInAnotherTransaction(Integer id, int expected, String message) throws SQLException {
		try (Connection connection = createConnection();
			 Statement checkStatement = connection.createStatement();
			 ResultSet rs = checkStatement.executeQuery("SELECT COUNT(*) FROM transaction_test WHERE id = " + id)) {

			assertTrue(rs.next());
			int count = rs.getInt(1);
			assertEquals(expected, count, message);
		}
	}
}
