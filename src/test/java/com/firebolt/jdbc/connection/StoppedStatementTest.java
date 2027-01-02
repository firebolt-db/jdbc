package com.firebolt.jdbc.connection;

import com.firebolt.jdbc.FireboltBackendType;
import com.firebolt.jdbc.cache.CacheService;
import com.firebolt.jdbc.client.HttpClientConfig;
import com.firebolt.jdbc.exception.ExceptionType;
import com.firebolt.jdbc.exception.FireboltException;
import com.firebolt.jdbc.resultset.compress.LZ4OutputStream;
import com.firebolt.jdbc.statement.preparedstatement.FireboltParquetStatement;
import com.firebolt.jdbc.type.ParserVersion;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import okhttp3.mockwebserver.Dispatcher;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;
import okhttp3.mockwebserver.SocketPolicy;
import okio.Buffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Named.named;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.Mockito.mock;

/**
 * If Firebolt stops a statement after it has started, it replies with status 200 and a body that holds only an error.
 * The statement fails then, and every other complete reply is a success.
 */
class StoppedStatementTest {

    private static final String INSERT = "INSERT INTO target VALUES (1)";
    private static final String SECOND_INSERT = "INSERT INTO target VALUES (2)";
    private static final String NEXT_INSERT = "INSERT INTO next_target VALUES (3)";
    private static final String UPLOAD = "INSERT INTO target SELECT * FROM read_parquet('upload://file1')";
    /** Part of every statement that writes to the table "target". */
    private static final String INTO_TARGET = "INSERT INTO target";

    private static final String CANCELED = "Query was canceled";
    private static final String TIMED_OUT = "Query was canceled with reason 'Query timeout expired (2000 ms)'";
    private static final String CANCELED_BODY = errorBody("{\n      \"description\": \"" + CANCELED + "\"\n    }");
    private static final String TABLE = "column1\nint\n1\n";

    private static final int MEGABYTE = 1024 * 1024;

    private ReplyingServer server;

    @BeforeEach
    void setUp() throws Exception {
        resetHttpClient();
        server = new ReplyingServer();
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

    enum ConnectionType {
        CORE {
            @Override
            FireboltConnection open(ReplyingServer server, String parameters) throws SQLException {
                return new FireboltCoreConnection("jdbc:firebolt:?url=http://" + ReplyingServer.HOST + ":" + server.getPort() + parameters,
                        new Properties());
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
            return "jdbc:firebolt:my_db?ssl=0&engine=my_engine&host=" + ReplyingServer.HOST + "&port=" + server.getPort();
        }
    }

    /** A connection type, whether the driver asks for compressed replies, and whether the error reply is compressed. */
    enum Environment {
        CORE(ConnectionType.CORE, "", "0", false),
        SERVICE_ACCOUNT(ConnectionType.SERVICE_ACCOUNT, "", "1", true),
        SERVICE_ACCOUNT_WITH_UNCOMPRESSED_ERROR(ConnectionType.SERVICE_ACCOUNT, "", "1", false),
        SERVICE_ACCOUNT_WITHOUT_COMPRESSION(ConnectionType.SERVICE_ACCOUNT, "&compress=0", "0", false),
        USER_PASSWORD(ConnectionType.USER_PASSWORD, "", "1", true),
        USER_PASSWORD_WITH_UNCOMPRESSED_ERROR(ConnectionType.USER_PASSWORD, "", "1", false),
        USER_PASSWORD_WITHOUT_COMPRESSION(ConnectionType.USER_PASSWORD, "&compress=0", "0", false);

        private final ConnectionType type;
        private final String parameters;
        /** The value of the parameter "compress" in the requests. */
        private final String compress;
        private final boolean errorIsCompressed;

        Environment(ConnectionType type, String parameters, String compress, boolean errorIsCompressed) {
            this.type = type;
            this.parameters = parameters;
            this.compress = compress;
            this.errorIsCompressed = errorIsCompressed;
        }

        FireboltConnection open(ReplyingServer server, String moreParameters) throws SQLException {
            return type.open(server, parameters + moreParameters);
        }

        MockResponse errorReply() {
            return errorIsCompressed ? reply(compress(CANCELED_BODY)) : reply(CANCELED_BODY);
        }
    }

    private interface Insertion {
        void insert(FireboltConnection connection) throws SQLException;
    }

    /** The ways to insert into the table "target". Where it is possible, they insert two rows. */
    enum Sending {
        EXECUTE("", connection -> execute(connection, INSERT)),
        EXECUTE_UPDATE("", connection -> {
            try (Statement statement = connection.createStatement()) {
                statement.executeUpdate(INSERT);
            }
        }),
        TWO_STATEMENTS("", connection -> execute(connection, INSERT + ";" + SECOND_INSERT)),
        BATCH("", connection -> {
            try (Statement statement = connection.createStatement()) {
                statement.addBatch(INSERT);
                statement.addBatch(SECOND_INSERT);
                statement.executeBatch();
            }
        }),
        PREPARED("", connection -> {
            try (PreparedStatement statement = connection.prepareStatement("INSERT INTO target VALUES (?)")) {
                statement.setInt(1, 1);
                statement.executeUpdate();
            }
        }),
        PREPARED_BATCH("", Sending::insertPreparedBatch),
        MERGED_PREPARED_BATCH("&merge_prepared_statement_batches=true", Sending::insertPreparedBatch),
        UPLOAD_OF_A_FILE("", connection -> {
            try (FireboltParquetStatement statement = connection.createParquetStatement()) {
                statement.executeUpdate(UPLOAD, Map.of("file1", new byte[] {1, 2, 3}));
            }
        });

        private final String parameters;
        private final Insertion insertion;

        Sending(String parameters, Insertion insertion) {
            this.parameters = parameters;
            this.insertion = insertion;
        }

        private static void insertPreparedBatch(FireboltConnection connection) throws SQLException {
            try (PreparedStatement statement = connection.prepareStatement("INSERT INTO target VALUES (?)")) {
                for (int row = 1; row <= 2; row++) {
                    statement.setInt(1, row);
                    statement.addBatch();
                }
                statement.executeBatch();
            }
        }
    }

    @ParameterizedTest
    @MethodSource("environmentsAndSendings")
    void insertFailsAfterErrorReplyAndNothingMoreIsSent(Environment environment, Sending sending) throws Exception {
        FireboltConnection connection = environment.open(server, sending.parameters);
        server.replyOnce(INTO_TARGET, environment.errorReply());

        FireboltException error = assertThrows(FireboltException.class, () -> sending.insertion.insert(connection));

        assertStopped(CANCELED, error);
        List<ReceivedRequest> requests = server.requestsWith(INTO_TARGET);
        assertEquals(1, requests.size());
        assertEquals(environment.compress, requests.get(0).compress);
    }

    @Test
    void insertFailsAfterErrorReplyInSeveralCompressedBlocks() throws Exception {
        FireboltConnection connection = Environment.SERVICE_ACCOUNT.open(server, "");
        server.replyOnce(INSERT, reply(compress(CANCELED_BODY, 100)));

        FireboltException error = assertThrows(FireboltException.class, () -> execute(connection, INSERT));

        assertStopped(CANCELED, error);
        assertEquals(1, server.requestsWith(INSERT).size());
    }

    @ParameterizedTest
    @MethodSource("errorBodiesAndTexts")
    void exceptionHasTheTextFromTheErrorReply(String body, String text) throws Exception {
        FireboltConnection connection = Environment.CORE.open(server, "");
        server.replyOnce(INSERT, reply(body));

        FireboltException error = assertThrows(FireboltException.class, () -> execute(connection, INSERT));

        assertStopped(text, error);
        assertEquals(1, server.requestsWith(INSERT).size());
    }

    static Stream<Arguments> errorBodiesAndTexts() {
        String canceled = "{\"description\": \"" + CANCELED + "\"}";
        String timedOut = "{\"description\": \"" + TIMED_OUT + "\"}";
        return Stream.of(
                arguments(named("timeout", errorBody(timedOut)), TIMED_OUT),
                arguments(named("two errors", errorBody(canceled + ", " + timedOut)), CANCELED + "; " + TIMED_OUT),
                arguments(named("escaped and non-ASCII characters", errorBody("{\"description\": \"\\\"a\\\"\\nb \\u00e9 ü 日\"}")),
                        named("the unescaped text", "\"a\"\nb é ü 日")),
                arguments(named("line break at the end", CANCELED_BODY + "\n"), CANCELED));
    }

    @ParameterizedTest
    @EnumSource(Environment.class)
    void statementAndConnectionStillWorkAfterErrorReply(Environment environment) throws Exception {
        FireboltConnection connection = environment.open(server, "");
        Statement statement = connection.createStatement();
        server.replyOnce(INSERT, environment.errorReply());
        assertThrows(FireboltException.class, () -> statement.execute(INSERT));

        statement.execute(NEXT_INSERT);
        assertEquals(1, server.requestsWith(NEXT_INSERT).size());

        execute(connection, NEXT_INSERT);
        assertEquals(2, server.requestsWith(NEXT_INSERT).size());
    }

    @ParameterizedTest
    @CsvSource({"COMMIT, Could not commit the transaction", "ROLLBACK, Could not rollback the transaction"})
    void noTransactionIsOpenAfterErrorReplyThatRemovesTheTransactionId(String sql, String message) throws Exception {
        FireboltConnection connection = openWithTransaction();
        server.replyOnce(sql, Environment.SERVICE_ACCOUNT.errorReply().setHeader("Firebolt-Remove-Parameters", "transaction_id"));

        failToEndTransaction(connection, sql, message);

        int requestsBefore = server.requests.size();
        connection.setAutoCommit(true);
        assertEquals(requestsBefore, server.requests.size());
        execute(connection, NEXT_INSERT);
        assertSentOnce(NEXT_INSERT, null);
    }

    @ParameterizedTest
    @CsvSource({"COMMIT, Could not commit the transaction", "ROLLBACK, Could not rollback the transaction"})
    void transactionStaysOpenAfterErrorReplyThatKeepsTheTransactionId(String sql, String message) throws Exception {
        FireboltConnection connection = openWithTransaction();
        server.replyOnce(sql, Environment.SERVICE_ACCOUNT.errorReply());

        failToEndTransaction(connection, sql, message);

        execute(connection, NEXT_INSERT);
        assertSentOnce(NEXT_INSERT, "1");
        assertEquals(1, server.requestsWith("BEGIN").size());
        server.requests.clear();
        connection.rollback();
        assertSentOnce("ROLLBACK", "1");
    }

    @Test
    void insertIsNotSentAfterErrorReplyToBegin() throws Exception {
        FireboltConnection connection = Environment.SERVICE_ACCOUNT.open(server, "");
        connection.setAutoCommit(false);
        server.replyOnce("BEGIN", Environment.SERVICE_ACCOUNT.errorReply());

        FireboltException error = assertThrows(FireboltException.class, () -> execute(connection, INSERT));

        assertEquals("Could not start transaction for query execution", error.getMessage());
        assertStopped(CANCELED, assertInstanceOf(FireboltException.class, error.getCause()));
        assertEquals(1, server.requestsWith("BEGIN").size());
        assertEquals(0, server.requestsWith(INSERT).size());

        server.replyOnce("BEGIN", replyThatSetsTransactionId("2"));
        execute(connection, NEXT_INSERT);
        assertEquals(2, server.requestsWith("BEGIN").size());
        // Only the reply to the second BEGIN has this ID, so the insert was sent after it.
        assertSentOnce(NEXT_INSERT, "2");
    }

    @ParameterizedTest
    @MethodSource("bodiesWithoutError")
    void insertSucceedsAfterOtherReply(String body) throws Exception {
        assertInsertSucceeds(Environment.CORE, reply(body));
    }

    static Stream<Arguments> bodiesWithoutError() {
        String bodyOnOneLine = CANCELED_BODY.replaceAll("\n *", "");
        return Stream.of(
                arguments(named("empty", "")),
                arguments(named("table", TABLE)),
                arguments(named("table that contains an error body", "column1\ntext\n" + bodyOnOneLine + "\n")),
                arguments(named("JSON without errors", "{\"query\": {\"query_id\": \"1\"}}")),
                arguments(named("no errors", "{\"errors\": []}")),
                arguments(named("errors is null", "{\"errors\": null}")),
                arguments(named("errors is a text", "{\"errors\": \"" + CANCELED + "\"}")),
                arguments(named("array around an error body", "[" + CANCELED_BODY + "]")),
                arguments(named("brace before other text", "{this is not JSON")),
                arguments(named("error body before more text", CANCELED_BODY + "\n" + TABLE)),
                arguments(named("two error bodies", CANCELED_BODY + "\n" + CANCELED_BODY)));
    }

    @ParameterizedTest
    @MethodSource("bodiesWithoutCompressedError")
    void insertSucceedsAfterOtherReplyWithCompressionOn(Environment environment, byte[] body) throws Exception {
        assertInsertSucceeds(environment, reply(body));
    }

    static Stream<Arguments> bodiesWithoutCompressedError() {
        byte[] compressedError = compress(CANCELED_BODY);
        byte[] wrongChecksum = compressedError.clone();
        wrongChecksum[0]++;
        byte[] randomBytes = new byte[1000];
        new Random(1).nextBytes(randomBytes);
        return Stream.of(Environment.SERVICE_ACCOUNT, Environment.USER_PASSWORD).flatMap(environment -> Stream.of(
                arguments(environment, named("empty", new byte[0])),
                arguments(environment, named("compressed table", compress(TABLE))),
                arguments(environment, named("large compressed table", compress(largeTable()))),
                arguments(environment, named("random bytes", randomBytes)),
                arguments(environment, named("half of a block", Arrays.copyOf(compressedError, compressedError.length / 2))),
                arguments(environment, named("block with a wrong checksum", wrongChecksum)),
                arguments(environment, named("block with a negative size", blockOfSize(-1))),
                arguments(environment, named("block with a huge size", blockOfSize(Integer.MAX_VALUE)))));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void insertSucceedsAfterLargeTable(boolean chunked) throws Exception {
        assertInsertSucceeds(Environment.CORE, largeReply(largeTable(), chunked));
    }

    /** The driver looks for an error only in small replies. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void insertSucceedsAfterErrorBodyOfMoreThanOneMegabyte(boolean chunked) throws Exception {
        String body = errorBody("{\"description\": \"" + "x".repeat(2 * MEGABYTE) + "\"}");

        assertInsertSucceeds(Environment.CORE, largeReply(body, chunked));
    }

    @ParameterizedTest
    @MethodSource("environmentsAndBrokenReplies")
    void replyIsLostWhenTheConnectionBreaksInTheErrorBody(Environment environment, MockResponse brokenReply) throws Exception {
        FireboltConnection connection = environment.open(server, "");
        server.replyOnce(INSERT, brokenReply);

        FireboltException error = assertThrows(FireboltException.class, () -> execute(connection, INSERT));

        assertInstanceOf(IOException.class, error.getCause());
        assertEquals(ExceptionType.ERROR, error.getType());
        assertNull(error.getSQLState());
        assertTrue(error.getMessage().contains("may have run"), error.getMessage());
        assertEquals(1, server.requestsWith(INSERT).size());
    }

    /** The server sends the first half of these replies before it closes the connection. */
    static Stream<Arguments> environmentsAndBrokenReplies() {
        String bodyAndSpaces = CANCELED_BODY + " ".repeat(CANCELED_BODY.length());
        return Stream.of(
                arguments(Environment.CORE, named("with a length", breaking(reply(CANCELED_BODY)))),
                arguments(Environment.CORE, named("chunked", breaking(new MockResponse().setChunkedBody(CANCELED_BODY, 10)))),
                arguments(Environment.CORE, named("after the whole error", breaking(reply(bodyAndSpaces)))),
                arguments(Environment.SERVICE_ACCOUNT, named("compressed", breaking(reply(compress(CANCELED_BODY))))),
                arguments(Environment.USER_PASSWORD, named("compressed", breaking(reply(compress(CANCELED_BODY))))));
    }

    /** Leaves out uploads on the username and password connection, because it doesn't support them. */
    static Stream<Arguments> environmentsAndSendings() {
        return Arrays.stream(Environment.values())
                .flatMap(environment -> Arrays.stream(Sending.values())
                        .filter(sending -> !(environment.type == ConnectionType.USER_PASSWORD && sending == Sending.UPLOAD_OF_A_FILE))
                        .map(sending -> arguments(environment, sending)));
    }

    /** Opens a connection on which the transaction 1 has begun. The driver sends BEGIN before the first statement. */
    private FireboltConnection openWithTransaction() throws SQLException {
        FireboltConnection connection = Environment.SERVICE_ACCOUNT.open(server, "");
        connection.setAutoCommit(false);
        server.replyOnce("BEGIN", replyThatSetsTransactionId("1"));
        execute(connection, INSERT);
        return connection;
    }

    private void failToEndTransaction(FireboltConnection connection, String sql, String message) {
        FireboltException error = assertThrows(FireboltException.class, sql.equals("COMMIT") ? connection::commit : connection::rollback);

        assertEquals(message, error.getMessage());
        assertStopped(CANCELED, assertInstanceOf(FireboltException.class, error.getCause()));
        assertSentOnce(sql, "1");
    }

    private void assertInsertSucceeds(Environment environment, MockResponse reply) throws SQLException {
        FireboltConnection connection = environment.open(server, "");
        server.replyOnce(INSERT, reply);

        assertDoesNotThrow(() -> execute(connection, INSERT));

        assertEquals(1, server.requestsWith(INSERT).size());
    }

    private static void assertStopped(String text, FireboltException error) {
        assertEquals(ExceptionType.ERROR, error.getType());
        assertNull(error.getSQLState());
        assertEquals(text, error.getErrorMessageFromServer());
        assertTrue(error.getMessage().contains(text), error.getMessage());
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

    /** The body of a real reply of Firebolt, with the given content of the array "errors". */
    private static String errorBody(String errors) {
        return "{\n"
                + "  \"errors\": [\n"
                + "    " + errors + "\n"
                + "  ],\n"
                + "  \"query\": {\n"
                + "    \"query_id\": \"7448f5b9-ccdd-47bd-a72f-37ca4108d04f\",\n"
                + "    \"query_label\": null,\n"
                + "    \"request_id\": \"12ae0206-ea6d-4911-b664-19b137e9f5f8\"\n"
                + "  },\n"
                + "  \"statistics\": {\n"
                + "    \"elapsed\": 2.018224483\n"
                + "  }\n"
                + "}";
    }

    private static String largeTable() {
        return "column1\ntext\n" + "some text\n".repeat(5 * MEGABYTE / 10);
    }

    private static MockResponse reply(String body) {
        return new MockResponse().setBody(body);
    }

    private static MockResponse reply(byte[] body) {
        return new MockResponse().setBody(new Buffer().write(body));
    }

    private static MockResponse largeReply(String body, boolean chunked) {
        return chunked ? new MockResponse().setChunkedBody(body, 8 * 1024) : reply(body);
    }

    private static MockResponse breaking(MockResponse reply) {
        return reply.setSocketPolicy(SocketPolicy.DISCONNECT_DURING_RESPONSE_BODY);
    }

    private static MockResponse replyThatSetsTransactionId(String id) {
        return new MockResponse().setHeader("Firebolt-Update-Parameters", "transaction_id=" + id);
    }

    private static byte[] compress(String text) {
        return compress(text, MEGABYTE);
    }

    private static byte[] compress(String text, int blockSize) {
        ByteArrayOutputStream compressed = new ByteArrayOutputStream();
        try (LZ4OutputStream stream = new LZ4OutputStream(compressed, blockSize)) {
            stream.write(text.getBytes(StandardCharsets.UTF_8));
            stream.flush();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return compressed.toByteArray();
    }

    /** A block with a header that gives this size for the compressed and for the uncompressed data. */
    private static byte[] blockOfSize(int size) {
        return ByteBuffer.allocate(100).order(ByteOrder.LITTLE_ENDIAN)
                .put(new byte[16]) // checksum
                .put((byte) 0x82)
                .putInt(size)
                .putInt(size)
                .array();
    }

    /** Records every request and replies 200 with an empty body, unless a test has set another reply. */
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
                    .orElseGet(() -> usualReply(recordedRequest.getRequestUrl().encodedPath()));
        }

        /** The username and password connection logs in and looks up its engine before the first statement. */
        private static MockResponse usualReply(String path) {
            if (path.equals("/auth/v1/login")) {
                return reply("{\"access_token\":\"my_token\",\"expires_in\":3600}");
            }
            if (path.endsWith("/engines:getIdByName")) {
                return reply("{\"engine_id\":{\"engine_id\":\"my_id\"}}");
            }
            if (path.endsWith("/engines/my_id")) {
                return reply("{\"engine\":{\"endpoint\":\"" + HOST + "\",\"current_status\":\"ENGINE_STATUS_RUNNING\"}}");
            }
            return new MockResponse();
        }

        @Override
        public void close() throws IOException {
            server.close();
        }
    }

    private static class ReceivedRequest {
        private final String compress;
        private final String transactionId;
        private final String body;

        ReceivedRequest(RecordedRequest request) {
            compress = request.getRequestUrl().queryParameter("compress");
            transactionId = request.getRequestUrl().queryParameter("transaction_id");
            body = request.getBody().readUtf8();
        }
    }
}
