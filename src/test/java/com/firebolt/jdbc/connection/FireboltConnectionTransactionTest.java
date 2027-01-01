package com.firebolt.jdbc.connection;

import com.firebolt.jdbc.cache.CacheService;
import com.firebolt.jdbc.client.query.StatementClient;
import com.firebolt.jdbc.client.query.StatementClientImpl;
import com.firebolt.jdbc.connection.settings.FireboltProperties;
import com.firebolt.jdbc.exception.ExceptionType;
import com.firebolt.jdbc.exception.FireboltException;
import com.firebolt.jdbc.service.FireboltAuthenticationService;
import com.firebolt.jdbc.service.FireboltEngineVersion2Service;
import com.firebolt.jdbc.service.FireboltGatewayUrlService;
import com.firebolt.jdbc.service.FireboltStatementService;
import com.firebolt.jdbc.statement.StatementInfoWrapper;
import com.firebolt.jdbc.statement.preparedstatement.FireboltParquetStatement;
import java.io.IOException;
import java.io.InputStream;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import okhttp3.OkHttpClient;
import okhttp3.mockwebserver.Dispatcher;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;
import okhttp3.mockwebserver.SocketPolicy;
import org.apache.commons.lang3.tuple.Pair;
import org.jetbrains.annotations.NotNull;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Transactions over HTTP against a fake engine, on both connection types that support them. The fake engine hands out
 * and removes the transaction parameters with the same headers as Firebolt Core 4.31 and 5.0.
 */
class FireboltConnectionTransactionTest {

	enum Backend {CORE, MANAGED}

	private MockWebServer server;
	private FakeEngine engine;

	@BeforeEach
	void setUp() throws IOException {
		server = new MockWebServer();
		engine = new FakeEngine();
		server.setDispatcher(engine);
		server.start();
	}

	@AfterEach
	void tearDown() throws IOException {
		server.shutdown();
	}

	/** T13 */
	@ParameterizedTest
	@EnumSource(Backend.class)
	void commitThatLosesAConflictHasTypeConflict(Backend backend) throws SQLException {
		try (FireboltConnection connection = connect(backend)) {
			connection.setAutoCommit(false);
			execute(connection, "INSERT INTO t VALUES (1)");
			engine.fail("COMMIT", 409, "Failed to commit transaction, error: 'detected 1 conflicts with 1 transactions on transaction commit'");

			FireboltException e = assertThrows(FireboltException.class, connection::commit);
			assertEquals(ExceptionType.CONFLICT, e.getType());
		}
	}

	/** B5: the other types, and the other two statements. */
	@ParameterizedTest
	@CsvSource({
			"CORE, 400, INVALID_REQUEST", "CORE, 429, TOO_MANY_REQUESTS", "CORE, 500, ERROR",
			"MANAGED, 400, INVALID_REQUEST", "MANAGED, 429, TOO_MANY_REQUESTS", "MANAGED, 500, ERROR"})
	void failedTransactionStatementsKeepTheTypeOfTheError(Backend backend, int status, ExceptionType type) throws SQLException {
		try (FireboltConnection connection = connect(backend)) {
			connection.setAutoCommit(false);

			engine.fail("BEGIN", status, "begin failed");
			FireboltException begin = assertThrows(FireboltException.class, () -> execute(connection, "INSERT INTO t VALUES (1)"));
			assertEquals(type, begin.getType());
			assertEquals(List.of("BEGIN TRANSACTION"), engine.sql(), "The statement must not run outside a transaction");
			engine.succeed("BEGIN");

			execute(connection, "INSERT INTO t VALUES (1)");
			engine.fail("COMMIT", status, "commit failed");
			assertEquals(type, assertThrows(FireboltException.class, connection::commit).getType());

			engine.fail("ROLLBACK", status, "rollback failed");
			assertEquals(type, assertThrows(FireboltException.class, connection::rollback).getType());
		}
	}

	/** B5: after rollback() the connection can be used again. */
	@ParameterizedTest
	@EnumSource(Backend.class)
	void connectionIsUsableAfterAFailedCommitAndRollback(Backend backend) throws SQLException {
		try (FireboltConnection connection = connect(backend)) {
			connection.setAutoCommit(false);
			execute(connection, "INSERT INTO t VALUES (1)");
			engine.fail("COMMIT", 409, "conflict");
			assertThrows(FireboltException.class, connection::commit);
			engine.succeed("COMMIT");
			connection.rollback();

			execute(connection, "INSERT INTO t VALUES (2)");
			connection.commit();
			assertEquals(List.of("BEGIN TRANSACTION", "INSERT INTO t VALUES (1)", "COMMIT", "ROLLBACK",
					"BEGIN TRANSACTION", "INSERT INTO t VALUES (2)", "COMMIT"), engine.sql());
		}
	}

	/** T14 */
	@ParameterizedTest
	@EnumSource(Backend.class)
	void closeDoesNotThrowWhenTheServerFailsTheRollback(Backend backend) throws SQLException {
		FireboltConnection connection = connect(backend);
		connection.setAutoCommit(false);
		execute(connection, "INSERT INTO t VALUES (1)");
		engine.fail("ROLLBACK", 500, "rollback failed");

		assertDoesNotThrow(connection::close);

		assertTrue(connection.isClosed());
		// Without this check the test would pass when close() sends no ROLLBACK at all
		assertEquals(List.of("BEGIN TRANSACTION", "INSERT INTO t VALUES (1)", "ROLLBACK"), engine.sql());
	}

	/** T14, with a server that hangs up instead of answering. */
	@ParameterizedTest
	@EnumSource(Backend.class)
	void closeDoesNotThrowWhenTheServerHangsUpOnTheRollback(Backend backend) throws SQLException {
		FireboltConnection connection = connect(backend);
		connection.setAutoCommit(false);
		execute(connection, "INSERT INTO t VALUES (1)");
		engine.hangUp("ROLLBACK");

		assertDoesNotThrow(connection::close);

		assertTrue(connection.isClosed());
		assertTrue(engine.sql().contains("ROLLBACK"), engine.sql().toString());
	}

	/**
	 * B4: close() rolls back the open transaction. Against a real engine this cannot be told from abandoning the
	 * transaction, because the tables look the same.
	 */
	@ParameterizedTest
	@EnumSource(Backend.class)
	void closeRollsBackTheOpenTransaction(Backend backend) throws SQLException {
		FireboltConnection connection = connect(backend);
		connection.setAutoCommit(false);
		execute(connection, "INSERT INTO t VALUES (1)");
		connection.close();
		connection.close(); // closing twice is allowed and does nothing

		assertTrue(connection.isClosed());
		assertEquals(List.of("BEGIN TRANSACTION", "INSERT INTO t VALUES (1)", "ROLLBACK"), engine.sql());
	}

	/** B4: there is nothing to roll back when no transaction is open. */
	@ParameterizedTest
	@EnumSource(Backend.class)
	void closeSendsNothingWhenNoTransactionIsOpen(Backend backend) throws SQLException {
		try (FireboltConnection connection = connect(backend)) {
			execute(connection, "INSERT INTO t VALUES (1)");
		}
		try (FireboltConnection connection = connect(backend)) {
			connection.setAutoCommit(false);
		}
		try (FireboltConnection connection = connect(backend)) {
			connection.setAutoCommit(false);
			execute(connection, "INSERT INTO t VALUES (2)");
			connection.commit();
		}
		assertEquals(List.of("INSERT INTO t VALUES (1)", "BEGIN TRANSACTION", "INSERT INTO t VALUES (2)", "COMMIT"), engine.sql());
	}

	/** T15 */
	@Test
	void coreSendsTheTransactionParametersUntilTheEngineRemovesThem() throws SQLException {
		try (FireboltConnection connection = connect(Backend.CORE)) {
			execute(connection, "INSERT INTO t VALUES (0)");
			connection.setAutoCommit(false);

			runOneOfEachKind(connection);
			connection.commit();
			runOneOfEachKind(connection);
			connection.rollback();

			connection.setAutoCommit(true);
			execute(connection, "INSERT INTO t VALUES (9)");
		}

		List<Query> queries = engine.queries;
		int kinds = 5;
		int perTransaction = kinds + 2; // BEGIN and COMMIT or ROLLBACK
		assertEquals(1 + 2 * perTransaction + 1, queries.size(), engine.sql().toString());
		assertOutsideTransaction(queries.get(0));
		assertTransaction(queries.subList(1, 1 + perTransaction), "tx-1", "COMMIT");
		assertTransaction(queries.subList(1 + perTransaction, 1 + 2 * perTransaction), "tx-2", "ROLLBACK");
		assertOutsideTransaction(queries.get(queries.size() - 1));
	}

	/** T15: a statement that was created before the transaction started belongs to it too. */
	@Test
	void coreSendsTheTransactionParametersForStatementsCreatedEarlier() throws SQLException {
		try (FireboltConnection connection = connect(Backend.CORE);
			 Statement statement = connection.createStatement();
			 PreparedStatement prepared = connection.prepareStatement("INSERT INTO t VALUES (?)");
			 FireboltParquetStatement upload = connection.createParquetStatement()) {
			connection.setAutoCommit(false);
			statement.execute("INSERT INTO t VALUES (1)");
			prepared.setInt(1, 2);
			prepared.execute();
			upload.execute("INSERT INTO t SELECT * FROM read_parquet('upload://f')", Map.of("f", new byte[] {1}));
			connection.commit();
		}
		assertTransaction(engine.queries, "tx-1", "COMMIT");
	}

	private static void runOneOfEachKind(FireboltConnection connection) throws SQLException {
		execute(connection, "INSERT INTO t VALUES (1)");
		try (PreparedStatement prepared = connection.prepareStatement("INSERT INTO t VALUES (?)")) {
			prepared.setInt(1, 2);
			prepared.executeUpdate();
		}
		try (FireboltParquetStatement upload = connection.createParquetStatement()) {
			upload.executeUpdate("INSERT INTO t SELECT * FROM read_parquet('upload://f')", Map.of("f", new byte[] {1}));
		}
		execute(connection, "SELECT 1");
		assertTrue(connection.isValid(10));
	}

	private static void assertOutsideTransaction(Query query) {
		assertNull(query.transactionId, query.sql);
		assertNull(query.sequenceId, query.sql);
	}

	/** BEGIN has no parameters, and everything after it has the id and the latest sequence id that the engine sent. */
	private static void assertTransaction(List<Query> queries, String id, String end) {
		assertEquals("BEGIN TRANSACTION", queries.get(0).sql);
		assertOutsideTransaction(queries.get(0));
		for (int i = 1; i < queries.size(); i++) {
			Query query = queries.get(i);
			assertEquals(id, query.transactionId, query.sql);
			assertEquals(i == 1 ? null : id + "-seq-" + (i - 1), query.sequenceId, query.sql);
		}
		assertEquals(end, queries.get(queries.size() - 1).sql);
	}

	private static void execute(FireboltConnection connection, String sql) throws SQLException {
		try (Statement statement = connection.createStatement()) {
			statement.execute(sql);
		}
	}

	private FireboltConnection connect(Backend backend) throws SQLException {
		return backend == Backend.CORE ? connectToCore() : connectToManaged();
	}

	private FireboltConnection connectToCore() throws SQLException {
		return new FireboltCoreConnection("jdbc:firebolt:?compress=false&url=http://" + server.getHostName() + ":" + server.getPort(), new Properties());
	}

	/** A managed connection whose login and engine lookup are mocked, and whose statements go to the fake engine. */
	private FireboltConnection connectToManaged() throws SQLException {
		Properties properties = new Properties();
		properties.put("client_id", "somebody");
		properties.put("client_secret", "pa$$word");
		properties.put("compress", "false");
		properties.put("ssl", "false");
		properties.put("port", String.valueOf(server.getPort()));

		FireboltAuthenticationService authentication = mock(FireboltAuthenticationService.class);
		when(authentication.getConnectionTokens(any(), any())).thenReturn(new FireboltConnectionTokens("token", 3600));
		FireboltGatewayUrlService gateway = mock(FireboltGatewayUrlService.class);
		when(gateway.getUrl(any(), any())).thenReturn("http://" + server.getHostName());
		FireboltEngineVersion2Service engines = mock(FireboltEngineVersion2Service.class);
		when(engines.getEngine(any(), any(), any(), any())).thenReturn(new Engine(server.getHostName(), "id", "eng", "db", null));

		LateBoundStatementClient client = new LateBoundStatementClient();
		FireboltConnection connection = new FireboltConnectionServiceSecret(Pair.of("jdbc:firebolt:db?env=dev&engine=eng&account=dev", properties),
				authentication, gateway, new FireboltStatementService(client), engines, ConnectionIdGenerator.getInstance(), mock(CacheService.class));
		client.delegate = new StatementClientImpl(httpClient(connection), connection, null, null);
		return connection;
	}

	private static OkHttpClient httpClient(FireboltConnection connection) throws SQLException {
		return connection.getHttpClient(connection.getSessionProperties());
	}

	/** The client needs the connection, and the connection needs the client. */
	private static class LateBoundStatementClient implements StatementClient {
		private StatementClient delegate;

		@Override
		public InputStream executeSqlStatement(StatementInfoWrapper statement, FireboltProperties properties, int queryTimeout,
											   boolean isServerAsync) throws SQLException {
			return delegate.executeSqlStatement(statement, properties, queryTimeout, isServerAsync);
		}

		@Override
		public InputStream executeSqlStatementWithFiles(StatementInfoWrapper statement, FireboltProperties properties, int queryTimeout,
														boolean isServerAsync, Map<String, byte[]> files) throws SQLException {
			return delegate.executeSqlStatementWithFiles(statement, properties, queryTimeout, isServerAsync, files);
		}

		@Override
		public void abortStatement(String label, FireboltProperties properties) throws SQLException {
			delegate.abortStatement(label, properties);
		}

		@Override
		public boolean isStatementRunning(String label) {
			return delegate.isStatementRunning(label);
		}
	}

	private static class Query {
		private final String sql;
		private final String transactionId;
		private final String sequenceId;

		private Query(String sql, String transactionId, String sequenceId) {
			this.sql = sql;
			this.transactionId = transactionId;
			this.sequenceId = sequenceId;
		}
	}

	private static class FakeEngine extends Dispatcher {
		// written by the server threads, read by the test thread
		private final List<Query> queries = new CopyOnWriteArrayList<>();
		private final Map<String, MockResponse> failures = new ConcurrentHashMap<>();
		private final AtomicInteger transactions = new AtomicInteger();
		private final AtomicInteger statementsInTransaction = new AtomicInteger();

		/** Makes the engine answer every statement that starts with this keyword with an error. */
		void fail(String keyword, int status, String description) {
			MockResponse response = new MockResponse().setResponseCode(status).setBody("{\"errors\":[{\"description\":\"" + description + "\"}]}");
			if (!keyword.equals("BEGIN")) {
				removeTransaction(response); // Core sends these headers with a failed COMMIT too
			}
			failures.put(keyword, response);
		}

		void hangUp(String keyword) {
			failures.put(keyword, new MockResponse().setSocketPolicy(SocketPolicy.DISCONNECT_AFTER_REQUEST));
		}

		void succeed(String keyword) {
			failures.remove(keyword);
		}

		List<String> sql() {
			return queries.stream().map(query -> query.sql).collect(Collectors.toList());
		}

		@NotNull
		@Override
		public MockResponse dispatch(@NotNull RecordedRequest request) {
			assertNotNull(request.getRequestUrl());
			String transactionId = request.getRequestUrl().queryParameter("transaction_id");
			Query query = new Query(sql(request), transactionId, request.getRequestUrl().queryParameter("transaction_sequence_id"));
			queries.add(query);

			String keyword = query.sql.split(" ")[0];
			MockResponse failure = failures.get(keyword);
			if (failure != null) {
				return failure;
			}
			MockResponse response = new MockResponse().setBody(keyword.equals("SELECT") ? "?column?\nint\n1\n" : "");
			if (keyword.equals("BEGIN")) {
				statementsInTransaction.set(0);
				return response.addHeader("Firebolt-Update-Parameters", "transaction_id=tx-" + transactions.incrementAndGet());
			}
			if (keyword.equals("COMMIT") || keyword.equals("ROLLBACK")) {
				return removeTransaction(response);
			}
			if (transactionId != null) {
				response.addHeader("Firebolt-Update-Parameters",
						"transaction_sequence_id=" + transactionId + "-seq-" + statementsInTransaction.incrementAndGet());
			}
			return response;
		}

		private static MockResponse removeTransaction(MockResponse response) {
			return response.addHeader("Firebolt-Remove-Parameters", "transaction_id")
					.addHeader("Firebolt-Remove-Parameters", "transaction_sequence_id");
		}

		/** The statement, without the semicolon that the driver adds: the body, or the part named "sql" of an upload. */
		private static String sql(RecordedRequest request) {
			String body = request.getBody().readUtf8();
			String contentType = request.getHeader("Content-Type");
			if (contentType != null && contentType.startsWith("multipart/")) {
				String part = body.substring(body.indexOf("name=\"sql\""));
				body = part.substring(part.indexOf("\r\n\r\n") + 4, part.indexOf("\r\n--"));
			}
			return body.replaceFirst(";\\s*$", "");
		}
	}
}
