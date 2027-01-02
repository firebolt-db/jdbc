package integration.tests.core;

import com.firebolt.jdbc.exception.FireboltException;
import com.firebolt.jdbc.testutils.TestTag;
import integration.ConnectionInfo;
import integration.IntegrationTest;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag(TestTag.CORE)
class CoreStatementTimeoutTest extends IntegrationTest {

	@BeforeEach
	void createTable() throws SQLException {
		dropTable();
		execute("CREATE TABLE statement_timeout_test (x BIGINT)");
	}

	@AfterEach
	void dropTable() throws SQLException {
		execute("DROP TABLE IF EXISTS statement_timeout_test");
	}

	@Test
	@Timeout(value = 2, unit = TimeUnit.MINUTES)
	void insertFailsWhenItsTimeRunsOut() throws SQLException {
		try (Connection connection = createConnection(ConnectionInfo.getInstance().getEngine(), Map.of("statement_timeout", "1000"));
			 Statement statement = connection.createStatement()) {
			FireboltException error = assertThrows(FireboltException.class, () -> statement.execute(
					"insert into statement_timeout_test select x from generate_series(1, 200000000000) g(x) where x % 1000000007 = 3"));

			assertTrue(String.valueOf(error.getErrorMessageFromServer()).contains("timeout expired"), error.toString());
		}
		try (Connection connection = createConnection();
			 Statement statement = connection.createStatement();
			 ResultSet resultSet = statement.executeQuery("SELECT count(*) FROM statement_timeout_test")) {
			assertTrue(resultSet.next());
			assertEquals(0, resultSet.getLong(1));
		}
	}

	private void execute(String sql) throws SQLException {
		try (Connection connection = createConnection(); Statement statement = connection.createStatement()) {
			statement.execute(sql);
		}
	}
}
