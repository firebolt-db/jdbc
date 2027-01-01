package com.firebolt.jdbc.connection;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import com.firebolt.jdbc.FireboltBackendType;
import com.firebolt.jdbc.cache.CacheService;
import com.firebolt.jdbc.client.HttpClientConfig;
import com.firebolt.jdbc.exception.ExceptionType;
import com.firebolt.jdbc.exception.FireboltException;
import com.firebolt.jdbc.statement.FireboltStatement;
import com.firebolt.jdbc.statement.preparedstatement.FireboltParquetStatement;
import com.firebolt.jdbc.type.ParserVersion;
import com.firebolt.jdbc.util.InputStreamUtil;
import java.io.IOException;
import java.lang.reflect.Field;
import java.net.InetAddress;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import okhttp3.mockwebserver.Dispatcher;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;
import okhttp3.mockwebserver.SocketPolicy;
import okio.Buffer;
import okio.GzipSource;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.Mockito.mock;

/**
 * A statement fails if the connection breaks after the server has started to reply.
 *
 * <p>The tests don't close their connections. Closing one cancels its running statement, so it would wait for a call
 * that hangs.
 */
class BrokenReplyTest {

    private static final String INSERT = "INSERT INTO target VALUES (1)";
    private static final String NEXT_INSERT = "INSERT INTO next_target VALUES (2)";
    private static final String UPLOAD = "INSERT INTO target SELECT * FROM read_parquet('upload://file1')";
    /** Part of every statement that writes to the table "target". */
    private static final String INTO_TARGET = "INSERT INTO target";

    private static final String UPDATE_PARAMETERS = "Firebolt-Update-Parameters";

    // Without an engine name, the driver ignores compress_request_payload and rejects async statements.
    private static final String COMMON_PARAMETERS = "&compress=0&engine=my_engine";

    private static final int CALL_LIMIT_SECONDS = 5;
    private static final int MEGABYTE = 1024 * 1024;

    private final Logger streamLogger = (Logger) LoggerFactory.getLogger(InputStreamUtil.class);
    private boolean callIsStuck;
    private ReplyingServer server;

    @BeforeEach
    void setUp() throws Exception {
        // A driver that reads a broken reply forever would otherwise fill the disk with warnings.
        streamLogger.setLevel(Level.OFF);
        resetHttpClient();
        server = new ReplyingServer();
    }

    @AfterEach
    void tearDown() throws Exception {
        server.close();
        resetHttpClient();
        if (!callIsStuck) {
            streamLogger.setLevel(null);
        }
    }

    private static void resetHttpClient() throws ReflectiveOperationException {
        Field instance = HttpClientConfig.class.getDeclaredField("instance");
        instance.setAccessible(true);
        instance.set(null, null);
    }

    /** Replies of which the server sends only the first half before it closes the connection. */
    enum BrokenReply {
        WITH_CONTENT_LENGTH {
            @Override
            MockResponse create() {
                return new MockResponse().setBody("x".repeat(100)).setSocketPolicy(SocketPolicy.DISCONNECT_DURING_RESPONSE_BODY);
            }
        },
        CHUNKED {
            @Override
            MockResponse create() {
                return new MockResponse().setChunkedBody("x".repeat(100), 10).setSocketPolicy(SocketPolicy.DISCONNECT_DURING_RESPONSE_BODY);
            }
        };

        abstract MockResponse create();
    }

    enum ConnectionType {
        CORE {
            @Override
            FireboltConnection open(ReplyingServer server, String parameters) throws SQLException {
                return new FireboltCoreConnection("jdbc:firebolt:?url=http://" + ReplyingServer.HOST + ":" + server.getPort()
                        + COMMON_PARAMETERS + parameters, new Properties());
            }
        },
        SERVICE_ACCOUNT {
            @Override
            FireboltConnection open(ReplyingServer server, String parameters) throws SQLException {
                return new LocalhostFireboltConnection(managedUrl(server) + "&cache_connection=false&access_token=my_token" + parameters,
                        new Properties(), mock(CacheService.class)) {
                    @Override
                    public FireboltBackendType getBackendType() {
                        return FireboltBackendType.CLOUD_2_0;
                    }
                };
            }
        },
        USER_PASSWORD {
            @Override
            FireboltConnection open(ReplyingServer server, String parameters) throws SQLException {
                return new FireboltConnectionUserPassword(managedUrl(server) + "&user=me@example.com&password=my_password" + parameters,
                        new Properties(), ParserVersion.LEGACY);
            }
        };

        abstract FireboltConnection open(ReplyingServer server, String parameters) throws SQLException;

        private static String managedUrl(ReplyingServer server) {
            return "jdbc:firebolt:my_db?ssl=0&host=" + ReplyingServer.HOST + "&port=" + server.getPort() + COMMON_PARAMETERS;
        }
    }

    /** The other ways to send an insert into the table "target". */
    enum Sending {
        UPLOAD_OF_A_FILE("") {
            @Override
            void insert(FireboltConnection connection) throws SQLException {
                try (FireboltParquetStatement statement = connection.createParquetStatement()) {
                    statement.executeUpdate(UPLOAD, Map.of("file1", new byte[] {1, 2, 3}));
                }
            }
        },
        PREPARED("") {
            @Override
            void insert(FireboltConnection connection) throws SQLException {
                try (PreparedStatement statement = connection.prepareStatement("INSERT INTO target VALUES (?)")) {
                    statement.setInt(1, 1);
                    statement.executeUpdate();
                }
            }
        },
        BATCH("") {
            @Override
            void insert(FireboltConnection connection) throws SQLException {
                insertBatch(connection);
            }
        },
        MERGED_BATCH("&merge_prepared_statement_batches=true") {
            @Override
            void insert(FireboltConnection connection) throws SQLException {
                insertBatch(connection);
            }
        },
        COMPRESSED("&compress_request_payload=true") {
            @Override
            void insert(FireboltConnection connection) throws SQLException {
                execute(connection, INSERT);
            }
        };

        private final String parameters;

        Sending(String parameters) {
            this.parameters = parameters;
        }

        abstract void insert(FireboltConnection connection) throws SQLException;

        private static void insertBatch(FireboltConnection connection) throws SQLException {
            try (PreparedStatement statement = connection.prepareStatement("INSERT INTO target VALUES (?)")) {
                for (int row = 1; row <= 3; row++) {
                    statement.setInt(1, row);
                    statement.addBatch();
                }
                statement.executeBatch();
            }
        }
    }

    @ParameterizedTest
    @MethodSource("typesAndBrokenReplies")
    void insertFailsWhenItsReplyBreaks(ConnectionType type, BrokenReply reply) throws Exception {
        FireboltConnection connection = type.open(server, "");
        server.replyOnce(INSERT, reply.create());

        FireboltException error = failureOf(() -> execute(connection, INSERT));

        assertReplyWasLost(error);
        assertEquals(1, server.requestsWith(INSERT).size());
    }

    @ParameterizedTest
    @MethodSource("typesAndSendings")
    void insertFailsHoweverItIsSent(ConnectionType type, Sending sending) throws Exception {
        FireboltConnection connection = type.open(server, sending.parameters);
        server.replyOnce(INTO_TARGET, BrokenReply.WITH_CONTENT_LENGTH.create());

        FireboltException error = failureOf(() -> sending.insert(connection));

        assertReplyWasLost(error);
        List<ReceivedRequest> requests = server.requestsWith(INTO_TARGET);
        assertEquals(1, requests.size());
        assertEquals(sending == Sending.COMPRESSED, requests.get(0).zipped);
    }

    @Test
    void insertFailsWhenTheRestOfItsReplyDoesNotArriveInTime() throws Exception {
        FireboltConnection connection = ConnectionType.CORE.open(server, "&socket_timeout_millis=500");
        // The server sends the second half after 2 seconds, long after the time limit of the driver.
        server.replyOnce(INSERT, new MockResponse().setBody("x".repeat(100)).throttleBody(50, 2, TimeUnit.SECONDS));

        FireboltException error = failureOf(() -> execute(connection, INSERT));

        assertReplyWasLost(error);
        assertInstanceOf(SocketTimeoutException.class, error.getCause());
        assertEquals(1, server.requestsWith(INSERT).size());
    }

    @Test
    void laterStatementsAreNotSentAfterBrokenReply() throws Exception {
        FireboltConnection connection = ConnectionType.CORE.open(server, "");
        server.replyOnce(INSERT, BrokenReply.WITH_CONTENT_LENGTH.create());

        FireboltException error = failureOf(() -> execute(connection, INSERT + ";" + NEXT_INSERT));

        assertReplyWasLost(error);
        assertEquals(1, server.requestsWith(INSERT).size());
        assertEquals(0, server.requestsWith(NEXT_INSERT).size());
    }

    @ParameterizedTest
    @EnumSource(ConnectionType.class)
    void statementAndConnectionStillWorkAfterBrokenReply(ConnectionType type) throws Exception {
        FireboltConnection connection = type.open(server, "");
        Statement statement = connection.createStatement();
        server.replyOnce(INSERT, BrokenReply.WITH_CONTENT_LENGTH.create());
        failureOf(() -> statement.execute(INSERT));

        statement.execute(NEXT_INSERT);
        assertEquals(1, server.requestsWith(NEXT_INSERT).size());

        execute(connection, NEXT_INSERT);
        assertEquals(2, server.requestsWith(NEXT_INSERT).size());
    }

    @ParameterizedTest
    @CsvSource({"COMMIT, Could not commit the transaction", "ROLLBACK, Could not rollback the transaction"})
    void endOfTransactionFailsWhenItsReplyBreaks(String sql, String message) throws Exception {
        FireboltConnection connection = ConnectionType.SERVICE_ACCOUNT.open(server, "");
        server.replyOnce("BEGIN", new MockResponse().setHeader(UPDATE_PARAMETERS, "transaction_id=1"));
        connection.setAutoCommit(false);
        execute(connection, INSERT);
        server.replyOnce(sql, BrokenReply.WITH_CONTENT_LENGTH.create());

        FireboltException error = failureOf(sql.equals("COMMIT") ? connection::commit : connection::rollback);

        assertTrue(error.getMessage().contains(message), error.getMessage());
        assertCausedByIOException(error);
        assertEquals(1, server.requestsWith(sql).size());
    }

    @Test
    void insertIsNotSentWhenTheReplyToBeginBreaks() throws Exception {
        FireboltConnection connection = openWithoutAutoCommit();

        FireboltException error = failToBegin(connection, brokenReplyThatSetsTransactionId());

        assertCausedByIOException(error);
        assertEquals(1, server.requestsWith("BEGIN").size());
        assertEquals(0, server.requestsWith(INSERT).size());
    }

    @Test
    void transactionCanBeRolledBackAfterTheReplyToBeginBreaks() throws Exception {
        FireboltConnection connection = openWithoutAutoCommit();
        failToBegin(connection, brokenReplyThatSetsTransactionId());

        connection.rollback();

        assertSentOnce("ROLLBACK", "1");
    }

    @Test
    void transactionCanBeUsedAfterTheReplyToBeginBreaks() throws Exception {
        FireboltConnection connection = openWithoutAutoCommit();
        failToBegin(connection, brokenReplyThatSetsTransactionId());

        execute(connection, NEXT_INSERT);
        connection.commit();

        assertEquals(1, server.requestsWith("BEGIN").size());
        assertSentOnce(NEXT_INSERT, "1");
        assertSentOnce("COMMIT", "1");
    }

    @Test
    void nextStatementBeginsTransactionIfBrokenReplyToBeginHasNoTransactionId() throws Exception {
        FireboltConnection connection = openWithoutAutoCommit();
        failToBegin(connection, BrokenReply.WITH_CONTENT_LENGTH.create());
        server.replyOnce("BEGIN", new MockResponse().setHeader(UPDATE_PARAMETERS, "transaction_id=2"));

        execute(connection, NEXT_INSERT);

        assertEquals(2, server.requestsWith("BEGIN").size());
        // Only the reply to the second BEGIN has this ID, so the insert was sent after it.
        assertSentOnce(NEXT_INSERT, "2");
    }

    @ParameterizedTest
    @ValueSource(strings = {"COMMIT", "ROLLBACK"})
    void noTransactionIsOpenAfterBrokenReplyThatRemovesTheTransactionId(String sql) throws Exception {
        FireboltConnection connection = openWithoutAutoCommit();
        begin(connection);
        server.replyOnce(sql, BrokenReply.WITH_CONTENT_LENGTH.create().setHeader("Firebolt-Remove-Parameters", "transaction_id"));
        failureOf(sql.equals("COMMIT") ? connection::commit : connection::rollback);
        int requestsBefore = server.requests.size();

        connection.setAutoCommit(true);
        assertEquals(requestsBefore, server.requests.size());

        execute(connection, NEXT_INSERT);
        assertSentOnce(NEXT_INSERT, null);
    }

    @Test
    void transactionCanBeRolledBackAfterTheReplyToCommitBreaks() throws Exception {
        FireboltConnection connection = openWithoutAutoCommit();
        begin(connection);
        server.replyOnce("COMMIT", BrokenReply.WITH_CONTENT_LENGTH.create());
        failureOf(connection::commit);

        connection.rollback();

        assertSentOnce("ROLLBACK", "1");
    }

    @ParameterizedTest
    @CsvSource({"0, false", "10, false", MEGABYTE + ", false", MEGABYTE + ", true"})
    void insertSucceedsWhenItsReplyIsComplete(int bytes, boolean chunked) throws Exception {
        FireboltConnection connection = ConnectionType.CORE.open(server, "");
        String body = "x".repeat(bytes);
        server.replyOnce(INSERT, chunked ? new MockResponse().setChunkedBody(body, 8 * 1024) : new MockResponse().setBody(body));

        assertDoesNotThrow(() -> execute(connection, INSERT));

        assertEquals(1, server.requestsWith(INSERT).size());
    }

    @Test
    void asyncInsertFailsWhenItsReplyBreaks() throws Exception {
        FireboltConnection connection = ConnectionType.CORE.open(server, "");
        FireboltStatement statement = (FireboltStatement) connection.createStatement();
        server.replyOnce(INSERT, BrokenReply.WITH_CONTENT_LENGTH.create());

        FireboltException error = failureOf(() -> statement.executeAsync(INSERT));

        assertCausedByIOException(error);
        List<ReceivedRequest> requests = server.requestsWith(INSERT);
        assertEquals(1, requests.size());
        assertTrue(requests.get(0).query.contains("async=true"), requests.get(0).query);
    }

    static Stream<Arguments> typesAndBrokenReplies() {
        return Arrays.stream(ConnectionType.values())
                .flatMap(type -> Arrays.stream(BrokenReply.values()).map(reply -> arguments(type, reply)));
    }

    /** Leaves out uploads on the username and password connection, because it doesn't support them. */
    static Stream<Arguments> typesAndSendings() {
        return Arrays.stream(ConnectionType.values())
                .flatMap(type -> Arrays.stream(Sending.values())
                        .filter(sending -> !(type == ConnectionType.USER_PASSWORD && sending == Sending.UPLOAD_OF_A_FILE))
                        .map(sending -> arguments(type, sending)));
    }

    private FireboltConnection openWithoutAutoCommit() throws SQLException {
        FireboltConnection connection = ConnectionType.SERVICE_ACCOUNT.open(server, "");
        connection.setAutoCommit(false);
        return connection;
    }

    /** Begins the transaction 1. The driver sends BEGIN by itself before the first statement. */
    private void begin(FireboltConnection connection) throws SQLException {
        server.replyOnce("BEGIN", new MockResponse().setHeader(UPDATE_PARAMETERS, "transaction_id=1"));
        execute(connection, INSERT);
    }

    private FireboltException failToBegin(FireboltConnection connection, MockResponse reply) throws Exception {
        server.replyOnce("BEGIN", reply);
        return failureOf(() -> execute(connection, INSERT));
    }

    private static MockResponse brokenReplyThatSetsTransactionId() {
        return BrokenReply.WITH_CONTENT_LENGTH.create().setHeader(UPDATE_PARAMETERS, "transaction_id=1");
    }

    private void assertSentOnce(String sql, String transactionId) {
        List<ReceivedRequest> requests = server.requestsWith(sql);
        assertEquals(1, requests.size());
        assertEquals(transactionId, requests.get(0).transactionId);
    }

    private static void execute(FireboltConnection connection, String sql) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    private interface Call {
        void run() throws SQLException;
    }

    /** Runs the call in a thread of its own, because a call that reads a broken reply forever can't be interrupted. */
    private FireboltException failureOf(Call call) throws Exception {
        FutureTask<Void> task = new FutureTask<>(() -> {
            call.run();
            return null;
        });
        Thread thread = new Thread(task, "call with a broken reply");
        thread.setDaemon(true);
        thread.start();
        try {
            task.get(CALL_LIMIT_SECONDS, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            return assertInstanceOf(FireboltException.class, e.getCause());
        } catch (TimeoutException e) {
            callIsStuck = true;
            return fail("The call did not return within " + CALL_LIMIT_SECONDS + " seconds");
        }
        return fail("The call succeeded although its reply was broken");
    }

    private static void assertReplyWasLost(FireboltException error) {
        assertInstanceOf(IOException.class, error.getCause());
        assertEquals(ExceptionType.ERROR, error.getType());
        assertNull(error.getSQLState());
        assertTrue(error.getMessage().contains("may have run"), error.getMessage());
    }

    private static void assertCausedByIOException(FireboltException error) {
        assertTrue(ExceptionUtils.indexOfType(error, IOException.class) > 0, () -> ExceptionUtils.getStackTrace(error));
    }

    /** Records every request and replies 200 with a complete body, unless a test has set another reply. */
    private static class ReplyingServer extends Dispatcher implements AutoCloseable {
        static final String HOST = "127.0.0.1";

        private final MockWebServer server = new MockWebServer();
        private final List<ReceivedRequest> requests = new CopyOnWriteArrayList<>();
        private final Map<String, MockResponse> nextReplies = new ConcurrentHashMap<>();

        ReplyingServer() throws IOException {
            server.setDispatcher(this);
            server.start(InetAddress.getByName(HOST), 0);
        }

        /** Sets the reply to the next request that contains the text. */
        void replyOnce(String text, MockResponse reply) {
            nextReplies.put(text, reply);
        }

        List<ReceivedRequest> requestsWith(String text) {
            return requests.stream().filter(request -> request.body.contains(text)).collect(Collectors.toList());
        }

        int getPort() {
            return server.getPort();
        }

        @Override
        public MockResponse dispatch(RecordedRequest recordedRequest) {
            ReceivedRequest request = new ReceivedRequest(recordedRequest);
            requests.add(request);
            return nextReplies.keySet().stream()
                    .filter(request.body::contains)
                    .findFirst()
                    .map(nextReplies::remove)
                    .orElseGet(() -> completeReply(recordedRequest.getRequestUrl().encodedPath(), request.query));
        }

        private static MockResponse completeReply(String path, String query) {
            if (path.equals("/auth/v1/login")) {
                return new MockResponse().setBody("{\"access_token\":\"my_token\",\"expires_in\":3600}");
            }
            if (path.endsWith("/engines:getIdByName")) {
                return new MockResponse().setBody("{\"engine_id\":{\"engine_id\":\"my_id\"}}");
            }
            if (path.endsWith("/engines/my_id")) {
                return new MockResponse().setBody("{\"engine\":{\"endpoint\":\"" + HOST + "\",\"current_status\":\"ENGINE_STATUS_RUNNING\"}}");
            }
            // The driver asks for an output format if it expects a result.
            return query.contains("output_format") ? new MockResponse().setBody("x\nint\n1\n") : new MockResponse();
        }

        @Override
        public void close() throws IOException {
            server.close();
        }
    }

    private static class ReceivedRequest {
        private final String query;
        private final String transactionId;
        private final String body;
        private final boolean zipped;

        ReceivedRequest(RecordedRequest request) {
            query = String.valueOf(request.getRequestUrl().query());
            transactionId = request.getRequestUrl().queryParameter("transaction_id");
            zipped = "gzip".equals(request.getHeader("Content-Encoding"));
            body = zipped ? unzip(request.getBody()) : request.getBody().readString(StandardCharsets.UTF_8);
        }

        private static String unzip(Buffer zipped) {
            Buffer plain = new Buffer();
            try (GzipSource source = new GzipSource(zipped)) {
                plain.writeAll(source);
            } catch (IOException e) {
                throw new IllegalStateException("The request body is not valid gzip", e);
            }
            return plain.readString(StandardCharsets.UTF_8);
        }
    }
}
