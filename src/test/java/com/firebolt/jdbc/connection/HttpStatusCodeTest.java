package com.firebolt.jdbc.connection;

import static com.firebolt.jdbc.exception.ExceptionType.CONFLICT;
import static com.firebolt.jdbc.exception.ExceptionType.ERROR;
import static com.firebolt.jdbc.exception.ExceptionType.UNAUTHORIZED;
import static java.lang.String.format;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.firebolt.FireboltDriver;
import com.firebolt.jdbc.cache.CacheServiceProvider;
import com.firebolt.jdbc.cache.CacheType;
import com.firebolt.jdbc.client.HttpClientConfig;
import com.firebolt.jdbc.exception.ExceptionType;
import com.firebolt.jdbc.exception.FireboltException;
import com.firebolt.jdbc.statement.FireboltStatement;
import com.firebolt.jdbc.statement.preparedstatement.FireboltParquetStatement;
import java.io.IOException;
import java.lang.reflect.Field;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import okhttp3.mockwebserver.Dispatcher;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;
import okhttp3.mockwebserver.SocketPolicy;
import org.jetbrains.annotations.NotNull;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * {@link FireboltException#getHttpStatusCode()} for errors that come out of the driver, against a fake engine.
 * <p>
 * Everything else about the exception (type, SQL state, server message and message) must stay as it was before the
 * method existed. Each test checks that first and the status last, so a wrong status fails on its own assertion.
 * <p>
 * The engine gives the same answer every time and no test counts requests, because the driver may send a request again.
 */
class HttpStatusCodeTest {

	private static final String SERVER_ERROR = "something went wrong on the server";
	private static final String INSERT = "INSERT INTO t VALUES (1)";
	private static final String UPLOAD = "INSERT INTO t SELECT * FROM read_parquet('upload://file')";
	private static final Map<String, byte[]> FILES = Map.of("file", new byte[] {'P', 'A', 'R', '1'});
	private static final String LOCAL_AUTH_DOCUMENT = "{\"$schema\":\"https://schemas.firebolt.io/discovery/v1/firebolt.json\","
			+ "\"instance\":{\"id\":\"01HZ\",\"auth\":{\"oauth\":{"
			+ "\"protectedResource\":{\"resource\":\"https://firebolt.io/instance/01HZ\"},"
			+ "\"authorizationServers\":[{\"name\":\"_local\",\"token_endpoint\":\"https://elsewhere.example.com/oauth/token\"}]}}}}";

	private MockWebServer server;
	private FakeEngine engine;

	@BeforeEach
	void setUp() throws Exception {
		resetHttpClient();
		server = new MockWebServer();
		engine = new FakeEngine();
		server.setDispatcher(engine);
		server.start();
	}

	@AfterEach
	void tearDown() throws Exception {
		server.shutdown();
		resetHttpClient();
	}

	/** Each test starts with a new HTTP client. */
	private static void resetHttpClient() throws ReflectiveOperationException {
		Field instance = HttpClientConfig.class.getDeclaredField("instance");
		instance.setAccessible(true);
		instance.set(null, null);
	}

	@ParameterizedTest(name = "HTTP {0}")
	@CsvSource({
			"400, INVALID_REQUEST,",
			"401, UNAUTHORIZED, 28000",
			"403, ERROR, 28000",
			"404, RESOURCE_NOT_FOUND,",
			"408, ERROR,",
			"409, CONFLICT,",
			"413, REQUEST_BODY_TOO_LARGE,",
			"429, TOO_MANY_REQUESTS,",
			"500, ERROR,",
			"502, ERROR,",
			"503, ERROR, 08006",
			"504, ERROR,"
	})
	void statementReportsTheStatusOfTheResponse(int status, ExceptionType type, String sqlState) throws SQLException {
		engine.answer = error(status, SERVER_ERROR);
		try (Connection connection = connectToCore(new Properties()); Statement statement = connection.createStatement()) {
			FireboltException e = assertThrows(FireboltException.class, () -> statement.executeQuery("SELECT 1"));
			assertServerError(e, status, type, sqlState);
			assertStatus(status, e);
		}
	}

	@ParameterizedTest(name = "HTTP {0}")
	@CsvSource({
			"400, INVALID_REQUEST",
			"409, CONFLICT",
			"500, ERROR"
	})
	void uploadReportsTheStatusOfTheResponse(int status, ExceptionType type) throws SQLException {
		engine.answer = error(status, SERVER_ERROR);
		try (Connection connection = connectToCore(new Properties());
				FireboltParquetStatement statement = connection.unwrap(FireboltConnection.class).createParquetStatement()) {
			FireboltException e = assertThrows(FireboltException.class, () -> statement.execute(UPLOAD, FILES));
			assertServerError(e, status, type, null);
			assertStatus(status, e);
		}
	}

	@ParameterizedTest(name = "{0}")
	@CsvSource({
			"HTTP status code: 401, Please associate user with your service account.",
			"Engine my_engine does not exist or not authorized, Please grant at least one role to user associated your service account."
	})
	void internalServerErrorThatTheDriverReportsAsUnauthorizedKeepsItsOwnStatus(String serverError, String advice) throws SQLException {
		engine.answer = error(500, serverError);
		try (Connection connection = connectToCore(new Properties()); Statement statement = connection.createStatement()) {
			FireboltException e = assertThrows(FireboltException.class, () -> statement.executeQuery("SELECT 1"));
			assertEquals(UNAUTHORIZED, e.getType());
			assertEquals(format("Could not query Firebolt at %s. %s", server.getHostName(), advice), e.getMessage());
			assertEquals(serverError, e.getErrorMessageFromServer());
			assertNull(e.getSQLState());
			assertStatus(500, e);
		}
	}

	@Test
	void statusIsEmptyWhenTheServerClosesTheConnectionWithoutAnswering() throws SQLException {
		engine.answer = new MockResponse().setSocketPolicy(SocketPolicy.DISCONNECT_AFTER_REQUEST);
		try (Connection connection = connectToCore(new Properties()); Statement statement = connection.createStatement()) {
			FireboltException e = assertThrows(FireboltException.class, () -> statement.executeQuery("SELECT 1"));
			assertEquals(ERROR, e.getType());
			assertInstanceOf(IOException.class, e.getCause());
			assertNoStatus(e);
		}
	}

	@Test
	void statusIsEmptyWhenTheConnectionIsRefused() throws Exception {
		// without credentials, opening a connection to Core sends nothing
		try (Connection connection = connectToCore(new Properties()); Statement statement = connection.createStatement()) {
			server.shutdown();
			FireboltException e = assertThrows(FireboltException.class, () -> statement.executeQuery("SELECT 1"));
			assertEquals(ERROR, e.getType());
			assertInstanceOf(ConnectException.class, e.getCause());
			assertNoStatus(e);
		}
	}

	@Test
	void statusIsEmptyWhenTheReadTimesOut() throws SQLException {
		engine.answer = new MockResponse().setSocketPolicy(SocketPolicy.NO_RESPONSE);
		Properties properties = new Properties();
		properties.setProperty("socket_timeout_millis", "200");
		try (Connection connection = connectToCore(properties); Statement statement = connection.createStatement()) {
			FireboltException e = assertThrows(FireboltException.class, () -> statement.executeQuery("SELECT 1"));
			assertEquals(ERROR, e.getType());
			assertInstanceOf(SocketTimeoutException.class, e.getCause());
			assertNoStatus(e);
		}
	}

	/** Unlike in the tests above, there was a response, and the connection dropped while its error text was read. */
	@Test
	void reportsTheStatusWhenTheConnectionDropsInTheMiddleOfAnErrorResponse() throws SQLException {
		engine.answer = error(500, "x".repeat(100_000)).setSocketPolicy(SocketPolicy.DISCONNECT_DURING_RESPONSE_BODY);
		try (Connection connection = connectToCore(new Properties()); Statement statement = connection.createStatement()) {
			FireboltException e = assertThrows(FireboltException.class, () -> statement.executeQuery("SELECT 1"));
			assertEquals(ERROR, e.getType());
			assertInstanceOf(IOException.class, e.getCause());
			assertStatus(500, e);
		}
	}

	@Test
	void statusIsEmptyOnAClosedConnection() throws SQLException {
		Connection connection = connectToCore(new Properties());
		Statement statement = connection.createStatement();
		connection.close();

		FireboltException fromStatement = assertThrows(FireboltException.class, () -> statement.executeQuery("SELECT 1"));
		assertEquals("Cannot proceed: statement closed", fromStatement.getMessage());
		assertNoStatus(fromStatement);

		FireboltException fromConnection = assertThrows(FireboltException.class, connection::createStatement);
		assertEquals("Cannot proceed: connection closed", fromConnection.getMessage());
		assertNoStatus(fromConnection);
	}

	@Test
	void statusIsEmptyWhenTheDriverRejectsAnUploadWithoutFiles() throws SQLException {
		try (Connection connection = connectToCore(new Properties());
				FireboltParquetStatement statement = connection.unwrap(FireboltConnection.class).createParquetStatement()) {
			FireboltException e = assertThrows(FireboltException.class, () -> statement.execute(UPLOAD, Map.of()));
			assertEquals("Files map cannot be null or empty", e.getMessage());
			assertNoStatus(e);
		}
	}

	@ParameterizedTest
	@ValueSource(strings = {"commit", "rollback"})
	void statusIsEmptyWhenTheDriverRejectsATransactionCommand(String command) throws SQLException {
		try (Connection connection = connectToManaged()) {
			FireboltException e = assertThrows(FireboltException.class, () -> endTransaction(connection, command));
			assertEquals(format("Cannot %s when auto-commit is enabled", command), e.getMessage());
			assertNoStatus(e);
		}
	}

	@ParameterizedTest
	@ValueSource(strings = {"commit", "rollback"})
	void endingATransactionReportsTheStatusOfTheResponse(String command) throws SQLException {
		engine.answers.put(command.toUpperCase(), error(409, SERVER_ERROR));
		try (Connection connection = connectToManaged(); Statement statement = connection.createStatement()) {
			connection.setAutoCommit(false);
			statement.execute(INSERT);
			FireboltException e = assertThrows(FireboltException.class, () -> endTransaction(connection, command));
			assertWrappedConflict(e, format("Could not %s the transaction", command));
			assertStatus(409, e);
		}
	}

	@Test
	void startingATransactionReportsTheStatusOfTheResponse() throws SQLException {
		engine.answers.put("BEGIN TRANSACTION", error(409, SERVER_ERROR));
		try (Connection connection = connectToManaged(); Statement statement = connection.createStatement()) {
			connection.setAutoCommit(false);
			FireboltException e = assertThrows(FireboltException.class, () -> statement.execute(INSERT));
			assertWrappedConflict(e, "Could not start transaction for query execution");
			assertStatus(409, e);
		}
	}

	/** The driver wraps the errors of asynchronous calls, and the wrapper has the type ERROR. */
	@ParameterizedTest(name = "with files: {0}")
	@ValueSource(booleans = {false, true})
	void asyncStatementReportsTheStatusOfTheResponse(boolean withFiles) throws SQLException {
		engine.answer = error(409, SERVER_ERROR);
		Properties properties = new Properties();
		// without an engine name the driver takes this for a system engine, and refuses to run anything asynchronously
		properties.setProperty("engine", "my_engine");
		try (Connection connection = connectToCore(properties);
				FireboltStatement statement = connection.createStatement().unwrap(FireboltStatement.class);
				FireboltParquetStatement upload = connection.unwrap(FireboltConnection.class).createParquetStatement()) {
			FireboltException e = assertThrows(FireboltException.class, () -> {
				if (withFiles) {
					upload.executeAsync(UPLOAD, FILES);
				} else {
					statement.executeAsync(INSERT);
				}
			});
			assertEquals(ERROR, e.getType());
			assertEquals("Error while reading query response", e.getMessage());
			assertInstanceOf(FireboltException.class, e.getCause());
			assertStatus(409, e);
		}
	}

	@ParameterizedTest
	@ValueSource(strings = {
			"{\"error\":\"invalid_client\",\"error_description\":\"Client authentication failed\"}",
			"Client authentication failed"
	})
	void failedLoginReportsTheStatusOfTheResponse(String body) {
		engine.answers.put("/.well-known/firebolt", new MockResponse().setBody(LOCAL_AUTH_DOCUMENT));
		engine.answers.put("/oauth/token", error(401, body));
		FireboltException e = assertThrows(FireboltException.class, () -> connectToCore(credentials()));
		assertEquals(ERROR, e.getType());
		assertTrue(e.getMessage().startsWith("Failed to connect to Firebolt with the error from the server: "), e.getMessage());
		assertTrue(e.getMessage().contains("Client authentication failed"), e.getMessage());
		assertInstanceOf(FireboltException.class, e.getCause());
		assertStatus(401, e);
	}

	/** The request that the driver sends before the login, to find out whether the engine needs one. */
	@Test
	void failedDiscoveryReportsTheStatusOfTheResponse() {
		engine.answers.put("/.well-known/firebolt", error(500, SERVER_ERROR));
		FireboltException e = assertThrows(FireboltException.class, () -> connectToCore(credentials()));
		assertEquals(ERROR, e.getType());
		assertTrue(e.getMessage().startsWith("Could not determine whether Firebolt Core at "), e.getMessage());
		assertStatus(500, e);
	}

	private static void assertStatus(int expected, FireboltException e) {
		assertEquals(OptionalInt.of(expected), e.getHttpStatusCode(), "HTTP status code");
	}

	private static void assertNoStatus(FireboltException e) {
		assertEquals(OptionalInt.empty(), e.getHttpStatusCode(), "HTTP status code");
	}

	/** What an error answer to a statement looks like apart from its status. */
	private void assertServerError(FireboltException e, int status, ExceptionType type, String sqlState) {
		assertEquals(type, e.getType());
		assertEquals(sqlState, e.getSQLState());
		if (status == 503) {
			assertEquals(format("Could not query Firebolt at %s. The engine is not running.", server.getHostName()), e.getMessage());
			assertNull(e.getErrorMessageFromServer());
			return;
		}
		String details = format("Server failed to execute query with the following error:%n%s%ninternal error:%n", SERVER_ERROR);
		if (status == 401 || status == 403) {
			String start = format("Could not query Firebolt at %s. The operation is not authorized or the token is expired and has been cleared from the cache.", server.getHostName());
			assertTrue(e.getMessage().startsWith(start), e.getMessage());
			assertTrue(e.getMessage().contains(details), e.getMessage());
		} else {
			assertTrue(e.getMessage().startsWith(details), e.getMessage());
		}
		assertEquals(SERVER_ERROR, e.getErrorMessageFromServer());
	}

	private static void assertWrappedConflict(FireboltException e, String message) {
		assertEquals(CONFLICT, e.getType());
		assertEquals(message, e.getMessage());
		assertNull(e.getSQLState());
		assertNull(e.getErrorMessageFromServer());
		assertEquals(SERVER_ERROR, assertInstanceOf(FireboltException.class, e.getCause()).getErrorMessageFromServer());
	}

	private static MockResponse error(int status, String body) {
		return new MockResponse().setResponseCode(status).setBody(body);
	}

	private static void endTransaction(Connection connection, String command) throws SQLException {
		if ("commit".equals(command)) {
			connection.commit();
		} else {
			connection.rollback();
		}
	}

	private Connection connectToCore(Properties properties) throws SQLException {
		String url = "http://" + server.getHostName() + ":" + server.getPort();
		return new FireboltDriver().connect("jdbc:firebolt:?url=" + url, properties);
	}

	/** Each call returns a new user, because the driver caches tokens for the whole process. */
	private static Properties credentials() {
		Properties properties = new Properties();
		properties.setProperty("user", "alice-" + UUID.randomUUID());
		properties.setProperty("password", "secret");
		properties.setProperty("allow_insecure_auth", "true");
		return properties;
	}

	/**
	 * A connection with the transaction code of managed Firebolt. The localhost connection inherits it, and takes an
	 * access token instead of logging in.
	 */
	private Connection connectToManaged() throws SQLException {
		Properties properties = new Properties();
		properties.setProperty("host", server.getHostName());
		properties.setProperty("port", String.valueOf(server.getPort()));
		properties.setProperty("ssl", "false");
		properties.setProperty("access_token", "made-up");
		properties.setProperty("cache_connection", "false");
		return new LocalhostFireboltConnection("jdbc:firebolt:db", properties, CacheServiceProvider.getInstance().getCacheService(CacheType.MEMORY));
	}

	/** Answers by path or by the start of the SQL text, and with {@link #answer} when neither is listed. */
	private static class FakeEngine extends Dispatcher {
		private final Map<String, MockResponse> answers = new ConcurrentHashMap<>(Map.of(
				"BEGIN TRANSACTION", new MockResponse().setHeader("Firebolt-Update-Parameters", "transaction_id=1")));
		private volatile MockResponse answer = new MockResponse();

		@NotNull
		@Override
		public MockResponse dispatch(@NotNull RecordedRequest request) {
			String path = String.valueOf(request.getPath());
			String body = request.getBody().readUtf8();
			return answers.entrySet().stream()
					.filter(e -> path.equals(e.getKey()) || body.startsWith(e.getKey()))
					.map(Map.Entry::getValue)
					.findFirst()
					.orElse(answer);
		}
	}
}
