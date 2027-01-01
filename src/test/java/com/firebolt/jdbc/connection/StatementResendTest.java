package com.firebolt.jdbc.connection;

import com.firebolt.jdbc.FireboltBackendType;
import com.firebolt.jdbc.cache.CacheService;
import com.firebolt.jdbc.client.HttpClientConfig;
import com.firebolt.jdbc.client.config.OkHttpClientCreator;
import com.firebolt.jdbc.client.query.StatementClientImpl;
import com.firebolt.jdbc.connection.StatementServer.ReceivedRequest;
import com.firebolt.jdbc.exception.ExceptionType;
import com.firebolt.jdbc.exception.FireboltException;
import com.firebolt.jdbc.statement.FireboltStatement;
import com.firebolt.jdbc.statement.StatementInfoWrapper;
import com.firebolt.jdbc.statement.StatementUtil;
import com.firebolt.jdbc.statement.preparedstatement.FireboltParquetStatement;
import com.firebolt.jdbc.type.ParserVersion;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.Socket;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import okhttp3.OkHttpClient;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.SocketPolicy;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import static java.util.stream.Collectors.joining;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.Mockito.mock;

/**
 * The driver must not send a statement again if the engine may have run it.
 */
class StatementResendTest {

    private static final String INSERT = "INSERT INTO target VALUES (1)";
    private static final String UPLOAD = "INSERT INTO target SELECT * FROM read_parquet('upload://file1')";
    private static final String SELECT = "SELECT * FROM target";
    private static final String COMMIT = "COMMIT";
    private static final String SET = "SET my_setting=1";
    private static final String USE_DATABASE = "USE DATABASE my_db";
    /** Part of every statement that writes to the table "target". */
    private static final String INTO_TARGET = "INSERT INTO target";

    private static final String DEFAULT_RETRIES = "";
    private static final String NO_RETRIES = "&max_retries=0";

    private static final String NO_USER_IN_ACCOUNT = "Received HTTP status code: 401 from the account service";
    private static final String NO_ENGINE_ACCESS = "Engine my_engine does not exist or not authorized";

    private static final byte[] FILE = new byte[1024 * 1024];

    static {
        new Random(0).nextBytes(FILE);
    }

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

    /** The ways to lose the reply to a statement that the server has received. */
    enum Loss {
        HTTP_408(new MockResponse().setResponseCode(408)),
        HTTP_502(new MockResponse().setResponseCode(502)),
        HTTP_503(new MockResponse().setResponseCode(503)),
        HTTP_504(new MockResponse().setResponseCode(504)),
        HTTP_503_WITH_RETRY_AFTER_0(new MockResponse().setResponseCode(503).setHeader("Retry-After", "0")),
        CONNECTION_CLOSED(new MockResponse().setSocketPolicy(SocketPolicy.DISCONNECT_AFTER_REQUEST));

        private final MockResponse answer;

        Loss(MockResponse answer) {
            this.answer = answer;
        }

        MockResponse answer() {
            return answer.clone();
        }
    }

    enum ConnectionType {
        CORE {
            @Override
            FireboltConnection open(StatementServer server, String parameters) throws SQLException {
                return new FireboltCoreConnection("jdbc:firebolt:?url=" + server.getUrl() + "&compress=0" + parameters, new Properties());
            }
        },
        SERVICE_ACCOUNT {
            @Override
            FireboltConnection open(StatementServer server, String parameters) throws SQLException {
                return new LocalhostFireboltConnection(managedUrl(server) + "&engine=my_engine&cache_connection=false&access_token=my_token" + parameters,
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
            FireboltConnection open(StatementServer server, String parameters) throws SQLException {
                return new FireboltConnectionUserPassword(managedUrl(server) + "&user=me@example.com&password=my_password" + parameters,
                        new Properties(), ParserVersion.LEGACY);
            }
        };

        abstract FireboltConnection open(StatementServer server, String parameters) throws SQLException;

        private static String managedUrl(StatementServer server) {
            return "jdbc:firebolt:my_db?ssl=0&compress=0&host=" + StatementServer.HOST + "&port=" + server.getPort();
        }
    }

    /** The ways to send an insert into the table "target". */
    enum Sending {
        UPLOAD_OF_A_FILE("") {
            @Override
            void insert(FireboltConnection connection) throws SQLException {
                upload(connection);
            }
        },
        PREPARED("") {
            @Override
            void insert(FireboltConnection connection) throws SQLException {
                insertPrepared(connection, "INSERT INTO target VALUES (?, ?)");
            }
        },
        PREPARED_WITH_PARAMETERS_ON_SERVER("&prepared_statement_param_style=fb_numeric") {
            @Override
            void insert(FireboltConnection connection) throws SQLException {
                insertPrepared(connection, "INSERT INTO target VALUES ($1, $2)");
            }
        },
        BATCH("") {
            @Override
            void insert(FireboltConnection connection) throws SQLException {
                insertBatch(connection, 3);
            }
        },
        MERGED_BATCH_OF_10000_ROWS("&merge_prepared_statement_batches=true") {
            @Override
            void insert(FireboltConnection connection) throws SQLException {
                insertBatch(connection, 10_000);
            }
        },
        // Without an engine name, the driver ignores compress_request_payload and rejects async statements.
        COMPRESSED("&engine=my_engine&compress_request_payload=true") {
            @Override
            void insert(FireboltConnection connection) throws SQLException {
                execute(connection, INSERT);
            }
        },
        ASYNC("&engine=my_engine") {
            @Override
            void insert(FireboltConnection connection) throws SQLException {
                try (Statement statement = connection.createStatement()) {
                    ((FireboltStatement) statement).executeAsync(INSERT);
                }
            }
        },
        ASYNC_UPLOAD("&engine=my_engine") {
            @Override
            void insert(FireboltConnection connection) throws SQLException {
                try (FireboltParquetStatement statement = connection.createParquetStatement()) {
                    statement.executeAsync(UPLOAD, Map.of("file1", FILE));
                }
            }
        };

        private final String parameters;

        Sending(String parameters) {
            this.parameters = parameters;
        }

        abstract void insert(FireboltConnection connection) throws SQLException;
    }

    @ParameterizedTest
    @MethodSource("allTypesAndLosses")
    void insertIsSentOnceWhenItsReplyIsLost(ConnectionType type, Loss loss) throws SQLException {
        try (FireboltConnection connection = openAndUse(type, DEFAULT_RETRIES)) {
            server.answerNext(INSERT, loss.answer());

            FireboltException error = assertThrows(FireboltException.class, () -> execute(connection, INSERT));

            assertSentOnce(INSERT, loss);
            assertSaysThatStatementMayHaveRun(error, loss);
        }
    }

    @ParameterizedTest
    @MethodSource("sendingsAndLosses")
    void insertIsSentOnceHoweverItIsSent(Sending sending, Loss loss) throws SQLException {
        try (FireboltConnection connection = openAndUse(ConnectionType.CORE, sending.parameters)) {
            server.answerNext(INTO_TARGET, loss.answer());

            FireboltException error = assertThrows(FireboltException.class, () -> sending.insert(connection));

            assertSentOnce(INTO_TARGET, loss);
            assertSaysThatStatementMayHaveRun(error, loss);
            assertEquals(sending == Sending.COMPRESSED, server.requestsWith(INTO_TARGET).get(0).isZipped());
        }
    }

    @ParameterizedTest
    @EnumSource(Loss.class)
    void batchStopsAtTheRowWhoseReplyIsLost(Loss loss) throws SQLException {
        try (FireboltConnection connection = openAndUse(ConnectionType.CORE, DEFAULT_RETRIES)) {
            server.answerNext("(500,", loss.answer());

            assertThrows(FireboltException.class, () -> insertBatch(connection, 1_000));

            assertSentOnce("(500,", loss);
            assertEquals(500, server.requestsWith(INTO_TARGET).size());
        }
    }

    // The driver sends the SELECT and the INSERT in one request.
    @ParameterizedTest
    @EnumSource(Loss.class)
    void mergedBatchThatStartsWithSelectIsSentOnce(Loss loss) throws SQLException {
        try (FireboltConnection connection = openAndUse(ConnectionType.CORE, "&merge_prepared_statement_batches=true");
             PreparedStatement statement = connection.prepareStatement("SELECT 1; INSERT INTO target VALUES (?)")) {
            statement.setInt(1, 1);
            statement.addBatch();
            server.answerNext(INTO_TARGET, loss.answer());

            assertThrows(FireboltException.class, statement::executeBatch);

            assertSentOnce(INTO_TARGET, loss);
        }
    }

    @ParameterizedTest
    @MethodSource("otherStatementsAndLosses")
    void otherStatementIsSentOnceWhenItsReplyIsLost(String sql, Loss loss) throws SQLException {
        try (FireboltConnection connection = openAndUse(ConnectionType.CORE, DEFAULT_RETRIES)) {
            server.answerNext(sql, loss.answer());

            assertThrows(FireboltException.class, () -> execute(connection, sql));

            assertSentOnce(sql, loss);
        }
    }

    @ParameterizedTest
    @MethodSource("managedTypesAndLosses")
    void commitIsSentOnceOnManagedConnections(ConnectionType type, Loss loss) throws SQLException {
        try (FireboltConnection connection = openAndUse(type, DEFAULT_RETRIES)) {
            server.answerNext(COMMIT, loss.answer());

            assertThrows(FireboltException.class, () -> execute(connection, COMMIT));

            assertSentOnce(COMMIT, loss);
        }
    }

    @ParameterizedTest
    @EnumSource(Loss.class)
    void commitMethodSendsCommitOnce(Loss loss) throws SQLException {
        try (FireboltConnection connection = openAndUse(ConnectionType.SERVICE_ACCOUNT, DEFAULT_RETRIES)) {
            insertInNewTransaction(connection);
            server.answerNext(COMMIT, loss.answer());

            FireboltException error = assertThrows(FireboltException.class, connection::commit);

            assertSentOnce(COMMIT, loss);
            assertSaysThatStatementMayHaveRun(error, loss);
        }
    }

    @ParameterizedTest
    @MethodSource("statementsInTransactionAndLosses")
    void statementInTransactionIsSentOnce(String sql, Loss loss) throws SQLException {
        try (FireboltConnection connection = openAndUse(ConnectionType.SERVICE_ACCOUNT, DEFAULT_RETRIES)) {
            insertInNewTransaction(connection);
            server.answerNext(textInRequest(sql), loss.answer());

            FireboltException error = assertThrows(FireboltException.class, () -> execute(connection, sql));

            assertSentOnce(textInRequest(sql), loss);
            assertEquals("1", server.requestsWith(textInRequest(sql)).get(0).getParameter("transaction_id"));
            if (sql.equals(SELECT)) {
                assertDoesNotSayThatStatementMayHaveRun(error);
            }
        }
    }

    @ParameterizedTest
    @EnumSource(Loss.class)
    void selectIsResentAfterTheTransactionHasEnded(Loss loss) throws SQLException {
        try (FireboltConnection connection = openAndUse(ConnectionType.SERVICE_ACCOUNT, DEFAULT_RETRIES)) {
            insertInNewTransaction(connection);
            server.answerNext(COMMIT, new MockResponse().setHeader("Firebolt-Remove-Parameters", "transaction_id"));
            connection.commit();
            // With auto-commit off, the driver would start another transaction before the SELECT.
            connection.setAutoCommit(true);
            server.answerNext(SELECT, loss.answer());

            execute(connection, SELECT);

            assertSent(2, SELECT, loss);
            assertNull(server.requestsWith(SELECT).get(0).getParameter("transaction_id"));
        }
    }

    @ParameterizedTest
    @MethodSource("insertsAfterCommentsAndLosses")
    void insertAfterCommentThatNamesSelectIsSentOnce(String sql, Loss loss) throws SQLException {
        try (FireboltConnection connection = openAndUse(ConnectionType.CORE, DEFAULT_RETRIES)) {
            server.answerNext(INSERT, loss.answer());

            assertThrows(FireboltException.class, () -> execute(connection, sql));

            assertSentOnce(INSERT, loss);
        }
    }

    @ParameterizedTest
    @MethodSource("resendableStatementsAndLosses")
    void readOnlyStatementIsResentWhenItsReplyIsLost(String sql, Loss loss) throws SQLException {
        try (FireboltConnection connection = openAndUse(ConnectionType.CORE, DEFAULT_RETRIES)) {
            server.answerNext(textInRequest(sql), loss.answer());

            execute(connection, sql);

            assertSent(2, textInRequest(sql), loss);
        }
    }

    @ParameterizedTest
    @EnumSource(Loss.class)
    void connectionToDatabaseOpensWhenTheReplyToUseDatabaseIsLost(Loss loss) throws SQLException {
        String useDatabase = "USE DATABASE \"my_db\"";
        try (FireboltConnection ignored = openAndUse(ConnectionType.CORE, DEFAULT_RETRIES)) {
            server.answerNext(useDatabase, loss.answer());

            try (FireboltConnection connection = ConnectionType.CORE.open(server, "&database=my_db")) {
                assertFalse(connection.isClosed());
            }

            assertSent(2, useDatabase, loss);
        }
    }

    @ParameterizedTest
    @MethodSource("typesAndResendableStatementsAndLosses")
    void statementIsSentOnceWithoutRetries(ConnectionType type, String sql, Loss loss) throws SQLException {
        try (FireboltConnection connection = openAndUse(type, NO_RETRIES)) {
            server.answerNext(textInRequest(sql), loss.answer());

            FireboltException error = assertThrows(FireboltException.class, () -> execute(connection, sql));

            assertSentOnce(textInRequest(sql), loss);
            if (sql.equals(SELECT)) {
                assertDoesNotSayThatStatementMayHaveRun(error);
            }
        }
    }

    @Test
    void selectIsSentFourTimesByDefault() throws SQLException {
        try (FireboltConnection connection = openAndUse(ConnectionType.CORE, DEFAULT_RETRIES)) {
            server.answerAlways(SELECT, Loss.HTTP_502.answer());

            FireboltException error = assertThrows(FireboltException.class, () -> execute(connection, SELECT));

            assertEquals(4, server.requestsWith(SELECT).size());
            assertDoesNotSayThatStatementMayHaveRun(error);
        }
    }

    @ParameterizedTest
    @MethodSource("typesAndStatementsAndRetries")
    void statementIsSentOnceMoreAfter401(ConnectionType type, String sql, String retries) throws SQLException {
        try (FireboltConnection connection = openAndUse(type, retries)) {
            server.answerNext(sql, new MockResponse().setResponseCode(401));

            send(connection, sql);

            assertEquals(2, server.requestsWith(sql).size());
        }
    }

    // The 401 allows one more request. The lost reply allows none.
    @ParameterizedTest
    @EnumSource(Loss.class)
    void insertIsNotSentAgainWhenTheReplyAfter401IsLost(Loss loss) throws SQLException {
        try (FireboltConnection connection = openAndUse(ConnectionType.CORE, DEFAULT_RETRIES)) {
            server.answerNext(INSERT, new MockResponse().setResponseCode(401), loss.answer());

            FireboltException error = assertThrows(FireboltException.class, () -> execute(connection, INSERT));

            assertSent(2, INSERT, loss);
            assertSaysThatStatementMayHaveRun(error, loss);
        }
    }

    @ParameterizedTest
    @MethodSource("typesAndStatementsAndRetriesAndLoginTexts")
    void statementIsNotResentAfter500WithLoginText(ConnectionType type, String sql, String retries, String text) throws SQLException {
        try (FireboltConnection connection = openAndUse(type, retries)) {
            server.answerNext(sql, new MockResponse().setResponseCode(500).setBody(text));

            FireboltException error = assertThrows(FireboltException.class, () -> send(connection, sql));

            assertEquals(1, server.requestsWith(sql).size());
            assertEquals(ExceptionType.UNAUTHORIZED, error.getType());
        }
    }

    @ParameterizedTest
    @CsvSource({INSERT, SELECT})
    void statementIsNotResentAfterOther500(String sql) throws SQLException {
        try (FireboltConnection connection = openAndUse(ConnectionType.CORE, DEFAULT_RETRIES)) {
            server.answerNext(sql, new MockResponse().setResponseCode(500).setBody("Division by zero"));

            FireboltException error = assertThrows(FireboltException.class, () -> execute(connection, sql));

            assertEquals(1, server.requestsWith(sql).size());
            assertEquals(ExceptionType.ERROR, error.getType());
        }
    }

    @ParameterizedTest
    @MethodSource("redirectsAndStatementsAndRetries")
    void redirectIsFollowedWithTheFullBody(int status, String sql, String retries) throws Exception {
        try (StatementServer secondServer = new StatementServer();
             FireboltConnection connection = openAndUse(ConnectionType.CORE, retries)) {
            server.redirectTo(secondServer, status);

            send(connection, sql);

            List<ReceivedRequest> first = server.requestsWith(sql);
            List<ReceivedRequest> second = secondServer.requestsWith(sql);
            assertEquals(1, first.size());
            assertEquals(1, second.size());
            assertArrayEquals(first.get(0).getBody(), second.get(0).getBody());
            assertEquals(first.get(0).getContentType(), second.get(0).getContentType());
            if (sql.equals(UPLOAD)) {
                assertTrue(second.get(0).getBody().length > FILE.length, "The file is missing from the redirected request");
            }
        }
    }

    @ParameterizedTest
    @EnumSource(Loss.class)
    void insertIsSentOnceToEachServerWhenTheReplyAfterRedirectIsLost(Loss loss) throws Exception {
        try (StatementServer secondServer = new StatementServer()) {
            server.redirectTo(secondServer, 307);
            try (FireboltConnection connection = openAndUse(ConnectionType.CORE, DEFAULT_RETRIES)) {
                secondServer.answerNext(INSERT, loss.answer());

                FireboltException error = assertThrows(FireboltException.class, () -> execute(connection, INSERT));

                assertSentOnce(INSERT, loss);
                assertSent(secondServer, 1, INSERT, loss);
                assertSaysThatStatementMayHaveRun(error, loss);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("statementsAndRetries")
    void nextAddressIsTriedWhenTheFirstRefusesConnections(String sql, String retries) throws Exception {
        InetAddress refusing = InetAddress.getByName("127.0.0.2");
        InetAddress accepting = InetAddress.getByName(StatementServer.HOST);
        assertThrows(ConnectException.class, () -> new Socket(refusing, server.getPort()).close());
        String url = "jdbc:firebolt:?url=http://two-addresses.test:" + server.getPort() + "&compress=0" + retries;

        try (FireboltConnection connection = new FireboltCoreConnection(url, new Properties())) {
            OkHttpClient httpClient = OkHttpClientCreator.createClient(connection.getSessionProperties()).newBuilder()
                    .dns(host -> List.of(refusing, accepting))
                    .build();
            StatementClientImpl client = new StatementClientImpl(httpClient, connection, null, null);
            StatementInfoWrapper statement = StatementUtil.parseToStatementInfoWrappers(sql).get(0);

            try (InputStream reply = sql.equals(UPLOAD)
                    ? client.executeSqlStatementWithFiles(statement, connection.getSessionProperties(), 0, false, Map.of("file1", FILE))
                    : client.executeSqlStatement(statement, connection.getSessionProperties(), 0, false)) {
                reply.readAllBytes();
            }

            assertEquals(1, server.requestsWith(sql).size());
        }
    }

    @ParameterizedTest
    @MethodSource("openingOrdersAndLosses")
    void insertIsSentOnceOnBothConnections(int firstRetries, int secondRetries, Loss loss) throws SQLException {
        try (FireboltConnection first = openAndUse(ConnectionType.CORE, "&max_retries=" + firstRetries);
             FireboltConnection second = openAndUse(ConnectionType.CORE, "&max_retries=" + secondRetries)) {
            String insertOnFirst = "INSERT INTO target VALUES ('first')";
            String insertOnSecond = "INSERT INTO target VALUES ('second')";
            server.answerNext(insertOnFirst, loss.answer());
            server.answerNext(insertOnSecond, loss.answer());

            assertThrows(FireboltException.class, () -> execute(first, insertOnFirst));
            use(second);
            assertThrows(FireboltException.class, () -> execute(second, insertOnSecond));

            assertSentOnce(insertOnFirst, loss);
            assertSentOnce(insertOnSecond, loss);
        }
    }

    @ParameterizedTest
    @MethodSource("openingOrdersAndLosses")
    void selectIsSentOnceOnTheConnectionWithoutRetries(int firstRetries, int secondRetries, Loss loss) throws SQLException {
        try (FireboltConnection first = openAndUse(ConnectionType.CORE, "&max_retries=" + firstRetries);
             FireboltConnection second = openAndUse(ConnectionType.CORE, "&max_retries=" + secondRetries)) {
            FireboltConnection withoutRetries = firstRetries == 0 ? first : second;
            server.answerNext(SELECT, loss.answer());

            assertThrows(FireboltException.class, () -> execute(withoutRetries, SELECT));

            assertSentOnce(SELECT, loss);
        }
    }

    @ParameterizedTest
    @MethodSource("allTypesAndLosses")
    void connectionStillWorksAfterLostReply(ConnectionType type, Loss loss) throws SQLException {
        try (FireboltConnection connection = openAndUse(type, DEFAULT_RETRIES)) {
            insertAndLoseReply(connection, loss);

            String nextInsert = "INSERT INTO next_target VALUES (2)";
            execute(connection, nextInsert);

            assertEquals(1, server.requestsWith(nextInsert).size());
        }
    }

    @ParameterizedTest
    @MethodSource("allTypesAndLosses")
    void connectionWithQueryLabelInUrlStillWorksAfterLostReply(ConnectionType type, Loss loss) throws SQLException {
        try (FireboltConnection connection = openAndUse(type, "&query_label=my_label")) {
            insertAndLoseReply(connection, loss);

            String nextInsert = "INSERT INTO next_target VALUES (2)";
            execute(connection, nextInsert);

            assertEquals(1, server.requestsWith(nextInsert).size());
        }
    }

    // With SET, both statements really carry the same label on all connection types.
    @ParameterizedTest
    @MethodSource("allTypesAndLosses")
    void connectionWithQueryLabelFromSetStillWorksAfterLostReply(ConnectionType type, Loss loss) throws SQLException {
        try (FireboltConnection connection = openAndUse(type, DEFAULT_RETRIES)) {
            execute(connection, "SET query_label=my_label");
            insertAndLoseReply(connection, loss);

            String nextInsert = "INSERT INTO next_target VALUES (2)";
            execute(connection, nextInsert);

            List<ReceivedRequest> requests = server.requestsWith(nextInsert);
            assertEquals(1, requests.size());
            assertEquals("my_label", server.requestsWith(INSERT).get(0).getParameter("query_label"));
            assertEquals("my_label", requests.get(0).getParameter("query_label"));
        }
    }

    @ParameterizedTest
    @CsvSource({"400, INVALID_REQUEST", "409, CONFLICT", "429, TOO_MANY_REQUESTS"})
    void rejectedInsertIsSentOnce(int status, ExceptionType type) throws SQLException {
        try (FireboltConnection connection = openAndUse(ConnectionType.CORE, DEFAULT_RETRIES)) {
            server.answerNext(INSERT, new MockResponse().setResponseCode(status));

            FireboltException error = assertThrows(FireboltException.class, () -> execute(connection, INSERT));

            assertEquals(1, server.requestsWith(INSERT).size());
            assertEquals(type, error.getType());
        }
    }

    static Stream<Arguments> allTypesAndLosses() {
        return withLosses(ConnectionType.values());
    }

    static Stream<Arguments> managedTypesAndLosses() {
        return withLosses(ConnectionType.SERVICE_ACCOUNT, ConnectionType.USER_PASSWORD);
    }

    static Stream<Arguments> sendingsAndLosses() {
        return withLosses(Sending.values());
    }

    static Stream<Arguments> otherStatementsAndLosses() {
        return withLosses(
                COMMIT,
                "ROLLBACK",
                "BEGIN",
                "CALL my_procedure()",
                "EXPLAIN (ANALYZE) INSERT INTO target VALUES (1)",
                "EXPLAIN SELECT 1");
    }

    static Stream<Arguments> insertsAfterCommentsAndLosses() {
        return withLosses(
                "/* select */ " + INSERT,
                "-- select\n" + INSERT);
    }

    static Stream<Arguments> resendableStatementsAndLosses() {
        return withLosses(
                "SELECT 1",
                "sElEcT 1",
                "(SELECT 1)",
                "( SELECT 1 )",
                "with x as (select 1) select * from x",
                "SHOW TABLES",
                "DESCRIBE my_table",
                "EXISTS (SELECT 1)",
                "/* insert */ SELECT 1",
                "-- insert\nSELECT 1",
                SET,
                USE_DATABASE,
                "USE ENGINE my_engine");
    }

    static Stream<Arguments> statementsInTransactionAndLosses() {
        return withLosses(SELECT, SET, USE_DATABASE);
    }

    static Stream<Arguments> typesAndResendableStatementsAndLosses() {
        return typesAndStatements(SELECT, SET, USE_DATABASE)
                .flatMap(arguments -> Arrays.stream(Loss.values()).map(loss -> append(arguments, loss)));
    }

    static Stream<Arguments> typesAndStatementsAndRetries() {
        return typesAndStatements(INSERT, UPLOAD, COMMIT).flatMap(StatementResendTest::withRetries);
    }

    static Stream<Arguments> typesAndStatementsAndRetriesAndLoginTexts() {
        return typesAndStatements(INSERT, UPLOAD, COMMIT, SELECT).flatMap(StatementResendTest::withRetries)
                .flatMap(arguments -> Stream.of(append(arguments, NO_USER_IN_ACCOUNT), append(arguments, NO_ENGINE_ACCESS)));
    }

    static Stream<Arguments> redirectsAndStatementsAndRetries() {
        return Stream.of(307, 308)
                .flatMap(status -> Stream.of(arguments(status, INSERT), arguments(status, UPLOAD)))
                .flatMap(StatementResendTest::withRetries);
    }

    static Stream<Arguments> statementsAndRetries() {
        return Stream.of(arguments(INSERT), arguments(UPLOAD), arguments(SELECT)).flatMap(StatementResendTest::withRetries);
    }

    static Stream<Arguments> openingOrdersAndLosses() {
        return Arrays.stream(Loss.values()).flatMap(loss -> Stream.of(arguments(3, 0, loss), arguments(0, 3, loss)));
    }

    private static Stream<Arguments> withLosses(Object... values) {
        return Arrays.stream(values).flatMap(value -> Arrays.stream(Loss.values()).map(loss -> arguments(value, loss)));
    }

    private static Stream<Arguments> withRetries(Arguments arguments) {
        return Stream.of(append(arguments, DEFAULT_RETRIES), append(arguments, NO_RETRIES));
    }

    /** Leaves out uploads on the username and password connection, because it doesn't support them. */
    private static Stream<Arguments> typesAndStatements(String... statements) {
        return Arrays.stream(ConnectionType.values())
                .flatMap(type -> Arrays.stream(statements)
                        .filter(sql -> !(type == ConnectionType.USER_PASSWORD && sql.equals(UPLOAD)))
                        .map(sql -> arguments(type, sql)));
    }

    private static Arguments append(Arguments arguments, Object value) {
        return arguments(Stream.concat(Arrays.stream(arguments.get()), Stream.of(value)).toArray());
    }

    private FireboltConnection openAndUse(ConnectionType type, String parameters) throws SQLException {
        FireboltConnection connection = type.open(server, parameters);
        use(connection);
        return connection;
    }

    /** The HTTP client only resends after a closed connection if it has used that connection before. */
    private static void use(FireboltConnection connection) throws SQLException {
        execute(connection, "INSERT INTO warm_up VALUES (0)");
        execute(connection, "SELECT 'warm up'");
    }

    private static void send(FireboltConnection connection, String sql) throws SQLException {
        if (sql.equals(UPLOAD)) {
            upload(connection);
        } else {
            execute(connection, sql);
        }
    }

    private static void execute(FireboltConnection connection, String sql) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            if (statement.execute(sql)) {
                try (ResultSet resultSet = statement.getResultSet()) {
                    assertTrue(resultSet.next());
                    assertEquals(1, resultSet.getInt(1));
                }
            }
        }
    }

    /** The driver doesn't send the text of a SET. It sends a request with the setting as a URL parameter. */
    private static String textInRequest(String sql) {
        return sql.equals(SET) ? "my_setting=1" : sql;
    }

    private void insertInNewTransaction(FireboltConnection connection) throws SQLException {
        server.answerNext("BEGIN", new MockResponse().setHeader("Firebolt-Update-Parameters", "transaction_id=1"));
        connection.setAutoCommit(false);
        execute(connection, INSERT);
    }

    private static void upload(FireboltConnection connection) throws SQLException {
        try (FireboltParquetStatement statement = connection.createParquetStatement()) {
            statement.executeUpdate(UPLOAD, Map.of("file1", FILE));
        }
    }

    private static void insertPrepared(FireboltConnection connection, String sql) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setInt(1, 1);
            statement.setNull(2, java.sql.Types.VARCHAR);
            statement.executeUpdate();
        }
    }

    private static void insertBatch(FireboltConnection connection, int rows) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("INSERT INTO target VALUES (?, ?)")) {
            for (int row : IntStream.rangeClosed(1, rows).toArray()) {
                statement.setInt(1, row);
                statement.setString(2, "text");
                statement.addBatch();
            }
            statement.executeBatch();
        }
    }

    /** Ignores whether the insert fails, because the tests above check that. */
    private void insertAndLoseReply(FireboltConnection connection, Loss loss) {
        server.answerNext(INSERT, loss.answer());
        try {
            execute(connection, INSERT);
        } catch (SQLException e) {
            // see above
        }
        assertUsedConnection(server, INSERT, loss);
    }

    private void assertSentOnce(String text, Loss loss) {
        assertSent(1, text, loss);
    }

    private void assertSent(int expected, String text, Loss loss) {
        assertSent(server, expected, text, loss);
    }

    private static void assertSent(StatementServer server, int expected, String text, Loss loss) {
        assertEquals(expected, server.requestsWith(text).size(), () -> "Number of requests with " + text);
        assertUsedConnection(server, text, loss);
    }

    private static void assertUsedConnection(StatementServer server, String text, Loss loss) {
        if (loss == Loss.CONNECTION_CLOSED) {
            assertTrue(server.requestsWith(text).get(0).cameOnUsedConnection(),
                    "The server closed a connection that had not been used before, so this case proves nothing");
        }
    }

    private static void assertDoesNotSayThatStatementMayHaveRun(FireboltException error) {
        assertFalse(error.getMessage().toLowerCase().contains("may have run"), error.getMessage());
    }

    private static void assertSaysThatStatementMayHaveRun(FireboltException error, Loss loss) {
        assertEquals(ExceptionType.ERROR, error.getType());
        assertTrue(error.getMessage().toLowerCase().contains("may have run"), error.getMessage());
        if (loss == Loss.CONNECTION_CLOSED) {
            String chain = ExceptionUtils.getThrowableList(error).stream().map(Object::toString).collect(joining("\n"));
            assertTrue(ExceptionUtils.indexOfType(error, IOException.class) >= 0, chain);
        }
    }
}
