package com.firebolt.jdbc.service;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.firebolt.jdbc.client.query.StatementClient;
import com.firebolt.jdbc.client.query.StatementClientImpl;
import com.firebolt.jdbc.connection.FireboltConnection;
import com.firebolt.jdbc.connection.settings.FireboltProperties;
import com.firebolt.jdbc.exception.FireboltException;
import com.firebolt.jdbc.resultset.FireboltResultSet;
import com.firebolt.jdbc.statement.FireboltStatement;
import com.firebolt.jdbc.statement.StatementInfoWrapper;
import com.firebolt.jdbc.statement.StatementUtil;
import com.firebolt.jdbc.statement.preparedstatement.FireboltParquetStatement;
import okhttp3.OkHttpClient;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import static java.util.Optional.empty;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class FireboltStatementServiceTest {
	private static final int QUERY_TIMEOUT_SECONDS = 10;
	private static final boolean IS_ASYNC = true;
	private static final boolean IS_SYNC = false;
	private final FireboltProperties emptyFireboltProperties = FireboltProperties.builder().build();

	@Mock
	private StatementClient statementClient;

	@Test
	void shouldExecuteQueryAndCreateResultSet() throws SQLException {
		try (MockedConstruction<FireboltResultSet> mocked = Mockito.mockConstruction(FireboltResultSet.class)) {

			StatementInfoWrapper statementInfoWrapper = StatementUtil.parseToStatementInfoWrappers("SELECT 1").get(0);
			FireboltProperties fireboltProperties = fireboltProperties("firebolt1", false);
			FireboltStatementService fireboltStatementService = new FireboltStatementService(statementClient);
			FireboltStatement statement = mock(FireboltStatement.class);
			when(statement.getQueryTimeout()).thenReturn(QUERY_TIMEOUT_SECONDS);
			fireboltStatementService.execute(statementInfoWrapper, fireboltProperties, statement);
			verify(statementClient).executeSqlStatement(statementInfoWrapper, fireboltProperties, QUERY_TIMEOUT_SECONDS, IS_SYNC);
			assertEquals(1, mocked.constructed().size());
		}
	}

	@Test
	void shouldExecuteQueryWithLocalHostFormatParameters() throws SQLException {
		try (MockedConstruction<FireboltResultSet> mocked = Mockito.mockConstruction(FireboltResultSet.class)) {
			StatementInfoWrapper statementInfoWrapper = StatementUtil.parseToStatementInfoWrappers("SELECT 1").get(0);
			FireboltProperties fireboltProperties = fireboltProperties("localhost", false);
			FireboltStatementService fireboltStatementService = new FireboltStatementService(statementClient);
			FireboltStatement statement = mock(FireboltStatement.class);
			when(statement.getQueryTimeout()).thenReturn(-1);
			fireboltStatementService.execute(statementInfoWrapper, fireboltProperties, statement);
			assertEquals(1, mocked.constructed().size());
			verify(statementClient).executeSqlStatement(statementInfoWrapper, fireboltProperties, -1, IS_SYNC);
		}
	}

	@Test
	void shouldCancelQueryWithAllRequiredParams() throws SQLException {
		FireboltProperties fireboltProperties = fireboltProperties("firebolt1", false);
		FireboltStatementService fireboltStatementService = new FireboltStatementService(statementClient);
		fireboltStatementService.abortStatement("123", fireboltProperties);
		verify(statementClient).abortStatement("123", fireboltProperties);
	}

	@Test
	void shouldThrowExceptionWhenTryingToCancelQueryWithASystemEngine() {
		FireboltProperties fireboltProperties = fireboltProperties("firebolt1", true);
		StatementClient client = new StatementClientImpl(new OkHttpClient(), Mockito.mock(FireboltConnection.class), null, null);
		FireboltStatementService fireboltStatementService = new FireboltStatementService(client);
		assertThrows(FireboltException.class, () -> fireboltStatementService.abortStatement("123", fireboltProperties));
		verifyNoInteractions(statementClient);
	}

	@Test
	void shouldExecuteQueryWithParametersForSystemEngine() throws SQLException {
		try (MockedConstruction<FireboltResultSet> mocked = Mockito.mockConstruction(FireboltResultSet.class)) {
			StatementInfoWrapper statementInfoWrapper = StatementUtil.parseToStatementInfoWrappers("SELECT 1").get(0);
			FireboltProperties fireboltProperties = fireboltProperties("firebolt1", true);
			FireboltStatementService fireboltStatementService = new FireboltStatementService(statementClient);
			FireboltStatement statement = mock(FireboltStatement.class);
			when(statement.getQueryTimeout()).thenReturn(QUERY_TIMEOUT_SECONDS);
			fireboltStatementService.execute(statementInfoWrapper, fireboltProperties, statement);
			assertEquals(1, mocked.constructed().size());
			verify(statementClient).executeSqlStatement(statementInfoWrapper, fireboltProperties, QUERY_TIMEOUT_SECONDS, IS_SYNC);
		}
	}

	@Test
	void shouldBeEmptyWithNonQueryStatement() throws SQLException {
		StatementInfoWrapper statementInfoWrapper = StatementUtil
				.parseToStatementInfoWrappers("INSERT INTO ltv SELECT * FROM ltv_external").get(0);
		FireboltProperties fireboltProperties = fireboltProperties("localhost", false);

		FireboltStatementService fireboltStatementService = new FireboltStatementService(statementClient);
		FireboltStatement statement = mock(FireboltStatement.class);
		when(statement.getQueryTimeout()).thenReturn(-1);
		assertEquals(empty(), fireboltStatementService.execute(statementInfoWrapper, fireboltProperties, statement));
		verify(statementClient).executeSqlStatement(statementInfoWrapper, fireboltProperties, -1, IS_SYNC);
	}

	@Test
	void shouldExecuteQueryAsync() throws SQLException {
		StatementInfoWrapper statementInfoWrapper = StatementUtil
				.parseToStatementInfoWrappers("INSERT INTO ltv SELECT * FROM ltv_external").get(0);
		FireboltProperties fireboltProperties = fireboltProperties("localhost", false);

		FireboltStatementService fireboltStatementService = new FireboltStatementService(statementClient);
		FireboltStatement statement = mock(FireboltStatement.class);
		when(statement.getQueryTimeout()).thenReturn(QUERY_TIMEOUT_SECONDS);
		String jsonResult = "{\"token\":\"123\"}";
		when(statementClient.executeSqlStatement(statementInfoWrapper, fireboltProperties, QUERY_TIMEOUT_SECONDS, IS_ASYNC)).thenReturn(getMockInputStream(jsonResult));
		String asyncToken = fireboltStatementService.executeAsyncStatement(statementInfoWrapper, fireboltProperties, statement);
		assertEquals("123", asyncToken);
		verify(statementClient).executeSqlStatement(statementInfoWrapper, fireboltProperties, QUERY_TIMEOUT_SECONDS, IS_ASYNC);
	}

	@Test
	void shouldThrowExceptionWhenResponseIsEmpty() throws SQLException {
		StatementInfoWrapper statementInfoWrapper = StatementUtil
				.parseToStatementInfoWrappers("INSERT INTO ltv SELECT * FROM ltv_external").get(0);
		FireboltProperties fireboltProperties = fireboltProperties("localhost", false);

		FireboltStatementService fireboltStatementService = new FireboltStatementService(statementClient);
		FireboltStatement statement = mock(FireboltStatement.class);
		when(statement.getQueryTimeout()).thenReturn(QUERY_TIMEOUT_SECONDS);
		when(statementClient.executeSqlStatement(statementInfoWrapper, fireboltProperties, QUERY_TIMEOUT_SECONDS, IS_ASYNC)).thenReturn(getMockInputStream(""));
		FireboltException exception = assertThrows(FireboltException.class, () -> fireboltStatementService.executeAsyncStatement(statementInfoWrapper, fireboltProperties, statement));
		assertTrue(exception.getMessage().contains("Cannot read response from DB"));
		verify(statementClient).executeSqlStatement(statementInfoWrapper, fireboltProperties, QUERY_TIMEOUT_SECONDS, IS_ASYNC);
	}

	@Test
	void shouldThrowExceptionWhenResponseIsNull() throws SQLException {
		StatementInfoWrapper statementInfoWrapper = StatementUtil
				.parseToStatementInfoWrappers("INSERT INTO ltv SELECT * FROM ltv_external").get(0);
		FireboltProperties fireboltProperties = fireboltProperties("localhost", false);

		FireboltStatementService fireboltStatementService = new FireboltStatementService(statementClient);
		FireboltStatement statement = mock(FireboltStatement.class);
		when(statement.getQueryTimeout()).thenReturn(QUERY_TIMEOUT_SECONDS);

		//InputStream should never be null
		when(statementClient.executeSqlStatement(statementInfoWrapper, fireboltProperties, QUERY_TIMEOUT_SECONDS, IS_ASYNC)).thenReturn(null);
		FireboltException exception = assertThrows(FireboltException.class, () -> fireboltStatementService.executeAsyncStatement(statementInfoWrapper, fireboltProperties, statement));

		//Exception message when unexpected exception happens: InputStream is null
		assertTrue(exception.getMessage().contains("Error while reading query response"));
		verify(statementClient).executeSqlStatement(statementInfoWrapper, fireboltProperties, QUERY_TIMEOUT_SECONDS, IS_ASYNC);
	}

	@Test
	void abortStatementHttpRequest() throws SQLException {
		FireboltStatementService fireboltStatementService = new FireboltStatementService(statementClient);
		fireboltStatementService.abortStatement("id", emptyFireboltProperties);
		verify(statementClient).abortStatement("id", emptyFireboltProperties);
	}

	@ParameterizedTest
	@ValueSource(booleans = {true, false})
	void isStatementRunning(boolean running) {
		FireboltStatementService fireboltStatementService = new FireboltStatementService(statementClient);
		when(statementClient.isStatementRunning("id")).thenReturn(running);
		assertEquals(running, fireboltStatementService.isStatementRunning("id"));
	}

	@Test
	void shouldExecuteQueryWithFilesAndCreateResultSet() throws SQLException {
		StatementInfoWrapper statementInfoWrapper = StatementUtil.parseToStatementInfoWrappers("SELECT 1 FROM read_parquet('upload://file1')").get(0);
		FireboltProperties fireboltProperties = fireboltProperties("firebolt1", false);
		FireboltStatementService fireboltStatementService = new FireboltStatementService(statementClient);
		FireboltStatement statement = mock(FireboltStatement.class);
		when(statement.getQueryTimeout()).thenReturn(QUERY_TIMEOUT_SECONDS);
		Map<String, byte[]> files = Map.of("file1", "test content".getBytes());
		when(statementClient.executeSqlStatementWithFiles(statementInfoWrapper, fireboltProperties, QUERY_TIMEOUT_SECONDS, IS_SYNC, files))
				.thenReturn(getMockInputStream("result"));
		Optional<ResultSet> result = fireboltStatementService.executeWithFiles(statementInfoWrapper, fireboltProperties, statement, files);
		assertTrue(result.isPresent());
        assertInstanceOf(FireboltResultSet.class, result.get());
		verify(statementClient).executeSqlStatementWithFiles(statementInfoWrapper, fireboltProperties, QUERY_TIMEOUT_SECONDS, IS_SYNC, files);
	}

	@Test
	void shouldExecuteNonQueryWithFilesAndReturnEmpty() throws SQLException {
		StatementInfoWrapper statementInfoWrapper = StatementUtil
				.parseToStatementInfoWrappers("INSERT INTO ltv SELECT * FROM read_parquet('upload://file1')").get(0);
		FireboltProperties fireboltProperties = fireboltProperties("localhost", false);
		FireboltStatementService fireboltStatementService = new FireboltStatementService(statementClient);
		FireboltStatement statement = mock(FireboltStatement.class);
		when(statement.getQueryTimeout()).thenReturn(-1);
		Map<String, byte[]> files = Map.of("file1", "test content".getBytes());
		when(statementClient.executeSqlStatementWithFiles(statementInfoWrapper, fireboltProperties, -1, IS_SYNC, files))
				.thenReturn(getMockInputStream("result"));
		assertEquals(empty(), fireboltStatementService.executeWithFiles(statementInfoWrapper, fireboltProperties, statement, files));
		verify(statementClient).executeSqlStatementWithFiles(statementInfoWrapper, fireboltProperties, -1, IS_SYNC, files);
	}

	@Test
	void shouldExecuteQueryWithFilesForSystemEngine() throws SQLException {
		try (MockedConstruction<FireboltResultSet> mocked = Mockito.mockConstruction(FireboltResultSet.class)) {
			StatementInfoWrapper statementInfoWrapper = StatementUtil.parseToStatementInfoWrappers("SELECT 1 FROM read_parquet('upload://file1')").get(0);
			FireboltProperties fireboltProperties = fireboltProperties("firebolt1", true);
			FireboltStatementService fireboltStatementService = new FireboltStatementService(statementClient);
			FireboltStatement statement = mock(FireboltStatement.class);
			when(statement.getQueryTimeout()).thenReturn(QUERY_TIMEOUT_SECONDS);
			Map<String, byte[]> files = Map.of("file1", "test content".getBytes());
			when(statementClient.executeSqlStatementWithFiles(statementInfoWrapper, fireboltProperties, QUERY_TIMEOUT_SECONDS, IS_SYNC, files))
					.thenReturn(getMockInputStream("result"));
			Optional<ResultSet> result = fireboltStatementService.executeWithFiles(statementInfoWrapper, fireboltProperties, statement, files);
			assertTrue(result.isPresent());
			verify(statementClient).executeSqlStatementWithFiles(statementInfoWrapper, fireboltProperties, QUERY_TIMEOUT_SECONDS, IS_SYNC, files);
			assertEquals(1, mocked.constructed().size());
		}
	}

	@Test
	void shouldExecuteAsyncStatementWithFiles() throws SQLException {
		StatementInfoWrapper statementInfoWrapper = StatementUtil
				.parseToStatementInfoWrappers("INSERT INTO ltv SELECT * FROM read_parquet('upload://file1')").get(0);
		FireboltProperties fireboltProperties = fireboltProperties("localhost", false);
		FireboltStatementService fireboltStatementService = new FireboltStatementService(statementClient);
		FireboltStatement statement = mock(FireboltStatement.class);
		when(statement.getQueryTimeout()).thenReturn(QUERY_TIMEOUT_SECONDS);
		Map<String, byte[]> files = Map.of("file1", "test content".getBytes());
		String jsonResult = "{\"token\":\"async-token-123\"}";
		when(statementClient.executeSqlStatementWithFiles(statementInfoWrapper, fireboltProperties, QUERY_TIMEOUT_SECONDS, IS_ASYNC, files))
				.thenReturn(getMockInputStream(jsonResult));
		String asyncToken = fireboltStatementService.executeAsyncStatementWithFiles(statementInfoWrapper, fireboltProperties, statement, files);
		assertEquals("async-token-123", asyncToken);
		verify(statementClient).executeSqlStatementWithFiles(statementInfoWrapper, fireboltProperties, QUERY_TIMEOUT_SECONDS, IS_ASYNC, files);
	}

	@Test
	void shouldCloseReplyThatWasReadToItsEnd() throws SQLException, IOException {
		InputStream reply = mock(InputStream.class, CALLS_REAL_METHODS);
		doReturn(1, 2, -1).when(reply).read();
		when(statementClient.executeSqlStatement(any(), any(), anyInt(), anyBoolean())).thenReturn(reply);

		insert(new FireboltStatementService(statementClient));

		verify(reply, atLeastOnce()).close();
	}

	@Test
	void shouldCloseReplyThatBreaks() throws SQLException, IOException {
		IOException broken = new IOException("broken");
		InputStream reply = brokenReply(broken);
		when(statementClient.executeSqlStatement(any(), any(), anyInt(), anyBoolean())).thenReturn(reply);

		FireboltException error = assertThrows(FireboltException.class, () -> insert(new FireboltStatementService(statementClient)));

		assertSame(broken, error.getCause());
		verify(reply, atLeastOnce()).close();
	}

	@Test
	void shouldLogBrokenReplyAtMostOnce() throws SQLException, IOException {
		InputStream reply = brokenReply(new IOException("broken"));
		when(statementClient.executeSqlStatement(any(), any(), anyInt(), anyBoolean())).thenReturn(reply);
		FireboltStatement statement = new FireboltStatement(new FireboltStatementService(statementClient), emptyFireboltProperties, connection());

		List<ILoggingEvent> problems = problemsLoggedBy(() -> statement.execute("INSERT INTO target VALUES (1)"));

		assertTrue(problems.size() <= 1, problems::toString);
	}

	@Test
	void shouldLogBrokenReplyToUploadAtMostOnce() throws SQLException, IOException {
		InputStream reply = brokenReply(new IOException("broken"));
		when(statementClient.executeSqlStatementWithFiles(any(), any(), anyInt(), anyBoolean(), any())).thenReturn(reply);
		FireboltParquetStatement statement = new FireboltParquetStatement(new FireboltStatementService(statementClient), connection());

		List<ILoggingEvent> problems = problemsLoggedBy(() -> statement.execute(
				"INSERT INTO target SELECT * FROM read_parquet('upload://file1')", Map.of("file1", new byte[] {1})));

		assertTrue(problems.size() <= 1, problems::toString);
	}

	private void insert(FireboltStatementService service) throws SQLException {
		StatementInfoWrapper insert = StatementUtil.parseToStatementInfoWrappers("INSERT INTO target VALUES (1)").get(0);
		service.execute(insert, emptyFireboltProperties, mock(FireboltStatement.class));
	}

	/** The reply ends at some point, so that a driver that keeps reading doesn't hang. */
	private static InputStream brokenReply(IOException broken) throws IOException {
		InputStream reply = mock(InputStream.class, CALLS_REAL_METHODS);
		doThrow(broken, broken, broken).doReturn(-1).when(reply).read();
		return reply;
	}

	private FireboltConnection connection() {
		FireboltConnection connection = mock(FireboltConnection.class);
		when(connection.getSessionProperties()).thenReturn(emptyFireboltProperties);
		return connection;
	}

	/** Returns what the driver logs at WARN or higher while the call fails. */
	private static List<ILoggingEvent> problemsLoggedBy(Executable call) {
		Logger driverLogger = (Logger) LoggerFactory.getLogger("com.firebolt.jdbc");
		ListAppender<ILoggingEvent> appender = new ListAppender<>();
		appender.start();
		driverLogger.addAppender(appender);
		try {
			assertThrows(FireboltException.class, call);
		} finally {
			driverLogger.detachAppender(appender);
		}
		return appender.list.stream().filter(event -> event.getLevel().isGreaterOrEqual(Level.WARN)).collect(Collectors.toList());
	}

	private FireboltProperties fireboltProperties(String host, boolean systemEngine) {
		return FireboltProperties.builder().database("db").host(host).ssl(true).compress(false).bufferSize(65536).systemEngine(systemEngine).build();
	}

	private InputStream getMockInputStream(String jsonResult) {
		return new ByteArrayInputStream(jsonResult.getBytes());
	}
}
