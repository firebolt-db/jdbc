package com.firebolt.jdbc.connection;

import com.firebolt.jdbc.FireboltBackendType;
import com.firebolt.jdbc.cache.CacheService;
import com.firebolt.jdbc.client.HttpClientConfig;
import com.firebolt.jdbc.exception.ExceptionType;
import com.firebolt.jdbc.exception.FireboltException;
import com.firebolt.jdbc.statement.FireboltStatement;
import com.firebolt.jdbc.type.ParserVersion;
import java.lang.reflect.Field;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.OptionalInt;
import java.util.Properties;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.SocketPolicy;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * An error says that the statement may have run if, and only if, that is true.
 */
class LostReplyMessageTest {

	private static final String INSERT = "INSERT INTO target VALUES (1)";
	private static final String MAY_HAVE_RUN = "may have run";
	private static final String PASSWORD = "my_password";

	private StatementServer server;

	@BeforeEach
	void setUp() throws Exception {
		resetHttpClient();
		server = new StatementServer();
	}

	@AfterEach
	void tearDown() throws Exception {
		server.close();
		resetHttpClient();
	}

	private static void resetHttpClient() throws ReflectiveOperationException {
		Field instance = HttpClientConfig.class.getDeclaredField("instance");
		instance.setAccessible(true);
		instance.set(null, null);
	}

	@ParameterizedTest
	@ValueSource(booleans = {false, true})
	void refusedConnectionIsNotALostReply(boolean async) throws Exception {
		try (FireboltConnection connection = openCore()) {
			server.close();

			FireboltException error = assertThrows(FireboltException.class, () -> execute(connection, INSERT, async));

			assertFalse(error.getMessage().contains(MAY_HAVE_RUN), error.getMessage());
		}
	}

	@ParameterizedTest
	@CsvSource({"400,false", "400,true", "409,false", "409,true", "500,false", "500,true"})
	void answerFromTheEngineIsNotALostReply(int status, boolean async) throws SQLException {
		try (FireboltConnection connection = openCore()) {
			server.answerNext(INSERT, new MockResponse().setResponseCode(status));

			FireboltException error = assertThrows(FireboltException.class, () -> execute(connection, INSERT, async));

			assertFalse(error.getMessage().contains(MAY_HAVE_RUN), error.getMessage());
		}
	}

	@Test
	void lostReplyKeepsTheOtherDetailsOfTheError() throws SQLException {
		try (FireboltConnection connection = openCore()) {
			server.answerNext(INSERT, new MockResponse().setResponseCode(503));
			FireboltException error503 = assertThrows(FireboltException.class, () -> execute(connection, INSERT, false));
			server.answerNext(INSERT, new MockResponse().setResponseCode(502).setBody("my proxy"));
			FireboltException error502 = assertThrows(FireboltException.class, () -> execute(connection, INSERT, false));

			assertEquals("08006", error503.getSQLState());
			assertEquals(OptionalInt.of(503), error503.getHttpStatusCode());
			assertTrue(error503.getMessage().contains("The engine is not running."), error503.getMessage());
			assertEquals(OptionalInt.of(502), error502.getHttpStatusCode());
			assertEquals("my proxy", error502.getErrorMessageFromServer());
			assertEquals(ExceptionType.ERROR, error502.getType());
		}
	}

	@Test
	void asyncReplyThatBreaksOffIsALostReply() throws SQLException {
		try (FireboltConnection connection = openCore()) {
			server.answerNext(INSERT, new MockResponse().setBody("{\"token\":\"my_async_token\"}")
					.setSocketPolicy(SocketPolicy.DISCONNECT_DURING_RESPONSE_BODY));

			FireboltException error = assertThrows(FireboltException.class, () -> execute(connection, INSERT, true));

			assertTrue(error.getMessage().contains(MAY_HAVE_RUN), error.getMessage());
		}
	}

	@Test
	void lostReplyToBeginSaysThatTheQueryWasNotSent() throws SQLException {
		try (FireboltConnection connection = openWithServiceAccount()) {
			connection.setAutoCommit(false);
			server.answerNext("BEGIN", new MockResponse().setResponseCode(502));

			FireboltException error = assertThrows(FireboltException.class, () -> execute(connection, INSERT, false));

			assertEquals("Could not start transaction for query execution. BEGIN may have run, but the query was not sent.", error.getMessage());
			assertEquals(0, server.requestsWith(INSERT).size());
		}
	}

	@Test
	void rejectedCommitIsNotALostReply() throws SQLException {
		try (FireboltConnection connection = openWithServiceAccount()) {
			server.answerNext("BEGIN", new MockResponse().setHeader("Firebolt-Update-Parameters", "transaction_id=1"));
			connection.setAutoCommit(false);
			execute(connection, INSERT, false);
			server.answerNext("COMMIT", new MockResponse().setResponseCode(409));

			FireboltException error = assertThrows(FireboltException.class, connection::commit);

			assertEquals("Could not commit the transaction", error.getMessage());
			assertEquals(ExceptionType.CONFLICT, error.getType());
		}
	}

	// After the 401, the driver has to log in again. If that fails with a 503, the reply to the login is lost, not the
	// one to the statement.
	@Test
	void lostReplyToLoginIsNotALostReplyToTheStatement() throws SQLException {
		try (FireboltConnection connection = openWithPassword()) {
			server.answerNext(INSERT, new MockResponse().setResponseCode(401));
			server.answerNext(PASSWORD, new MockResponse().setResponseCode(503));

			FireboltException error = assertThrows(FireboltException.class, () -> execute(connection, INSERT, false));

			assertEquals(OptionalInt.of(503), error.getHttpStatusCode());
			assertEquals(1, server.requestsWith(INSERT).size());
			assertFalse(error.getMessage().contains(MAY_HAVE_RUN), error.getMessage());
		}
	}

	// Only a 401 for the statement allows another attempt.
	@Test
	void rejectedLoginIsNotRepeated() throws SQLException {
		try (FireboltConnection connection = openWithPassword()) {
			connection.removeExpiredTokens();
			int logins = server.requestsWith(PASSWORD).size();
			server.answerNext(PASSWORD, new MockResponse().setResponseCode(401), new MockResponse().setResponseCode(401));

			FireboltException error = assertThrows(FireboltException.class, () -> execute(connection, INSERT, false));

			assertEquals(OptionalInt.of(401), error.getHttpStatusCode());
			assertEquals(logins + 1, server.requestsWith(PASSWORD).size());
			assertEquals(0, server.requestsWith(INSERT).size());
		}
	}

	private FireboltConnection openWithPassword() throws SQLException {
		String url = "jdbc:firebolt:my_db?ssl=0&compress=0&max_retries=0&host=" + StatementServer.HOST + "&port=" + server.getPort()
				+ "&user=me@example.com&password=" + PASSWORD;
		return new FireboltConnectionUserPassword(url, new Properties(), ParserVersion.LEGACY);
	}

	private FireboltConnection openCore() throws SQLException {
		return new FireboltCoreConnection("jdbc:firebolt:?url=" + server.getUrl() + "&compress=0&engine=my_engine", new Properties());
	}

	private FireboltConnection openWithServiceAccount() throws SQLException {
		String url = "jdbc:firebolt:my_db?ssl=0&compress=0&host=" + StatementServer.HOST + "&port=" + server.getPort()
				+ "&engine=my_engine&cache_connection=false&access_token=my_token";
		return new LocalhostFireboltConnection(url, new Properties(), mock(CacheService.class)) {
			@Override
			public FireboltBackendType getBackendType() {
				return FireboltBackendType.CLOUD_2_0;
			}
		};
	}

	private static void execute(FireboltConnection connection, String sql, boolean async) throws SQLException {
		try (Statement statement = connection.createStatement()) {
			if (async) {
				((FireboltStatement) statement).executeAsync(sql);
			} else {
				statement.execute(sql);
			}
		}
	}
}
