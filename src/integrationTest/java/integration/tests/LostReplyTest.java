package integration.tests;

import com.firebolt.jdbc.exception.FireboltException;
import com.firebolt.jdbc.testutils.TestTag;
import integration.ConnectionInfo;
import integration.ConnectionOptions;
import integration.IntegrationTest;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.atomic.AtomicInteger;
import okhttp3.mockwebserver.Dispatcher;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;
import okhttp3.mockwebserver.SocketPolicy;
import okio.Buffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The driver must not send an insert again if the engine ran it and only the reply got lost.
 */
@Tag(TestTag.CORE)
class LostReplyTest extends IntegrationTest {

	private static final String CORE_URL = "http://localhost:3473";
	private static final String INSERT = "INSERT INTO lost_reply_test VALUES (1)";

	private ProxyThatLosesTheFirstInsertReply proxy;

	@BeforeEach
	void setUp() throws Exception {
		removeExistingClient();
		proxy = new ProxyThatLosesTheFirstInsertReply();
		executeOnCore("DROP TABLE IF EXISTS lost_reply_test");
		executeOnCore("CREATE TABLE lost_reply_test (id INT)");
	}

	@AfterEach
	void tearDown() throws Exception {
		executeOnCore("DROP TABLE IF EXISTS lost_reply_test");
		proxy.close();
		removeExistingClient();
	}

	@Test
	void insertIsLoadedOnceWhenConnectionClosesBeforeTheReply() throws SQLException {
		ConnectionOptions throughProxy = ConnectionOptions.builder()
				.database(ConnectionInfo.getInstance().getDatabase())
				.url(proxy.getUrl())
				.build();
		try (Connection connection = createConnectionWithOptions(throughProxy); Statement statement = connection.createStatement()) {
			// The HTTP client only resends after a closed connection if it has used that connection before.
			statement.execute("DELETE FROM lost_reply_test");

			Executable insert = () -> statement.execute(INSERT);
			assertAll(
					() -> assertThrows(FireboltException.class, insert),
					() -> assertTrue(proxy.lostReplyOnUsedConnection, "The proxy did not lose a reply on a used connection, so this test proves nothing"),
					() -> assertEquals(200, proxy.lostStatus, "The engine did not run the insert, so this test proves nothing"),
					() -> assertEquals(1, proxy.inserts.get(), "Number of times the insert was sent"),
					() -> assertEquals(1, countRows(), "Number of rows in the table"));
		}
	}

	private void executeOnCore(String sql) throws SQLException {
		try (Connection connection = createConnection(); Statement statement = connection.createStatement()) {
			statement.execute(sql);
		}
	}

	private int countRows() throws SQLException {
		try (Connection connection = createConnection(); Statement statement = connection.createStatement();
			 ResultSet resultSet = statement.executeQuery("SELECT COUNT(*) FROM lost_reply_test")) {
			assertTrue(resultSet.next());
			return resultSet.getInt(1);
		}
	}

	/**
	 * Forwards every request to Core and returns its reply. After Core has answered the first insert, it closes the
	 * connection instead.
	 */
	private static class ProxyThatLosesTheFirstInsertReply extends Dispatcher implements AutoCloseable {
		private final MockWebServer server = new MockWebServer();
		private final HttpClient core = HttpClient.newHttpClient();
		private final AtomicInteger inserts = new AtomicInteger();
		private volatile boolean lostReplyOnUsedConnection;
		private volatile int lostStatus;

		ProxyThatLosesTheFirstInsertReply() throws IOException {
			server.setDispatcher(this);
			server.start();
		}

		String getUrl() {
			return "http://localhost:" + server.getPort();
		}

		@Override
		public MockResponse dispatch(RecordedRequest request) throws InterruptedException {
			byte[] body = request.getBody().clone().readByteArray();
			HttpResponse<byte[]> reply = forward(request, body);
			if (new String(body).contains(INSERT) && inserts.incrementAndGet() == 1) {
				lostReplyOnUsedConnection = request.getSequenceNumber() > 0;
				lostStatus = reply.statusCode();
				return new MockResponse().setSocketPolicy(SocketPolicy.DISCONNECT_AFTER_REQUEST);
			}
			MockResponse response = new MockResponse().setResponseCode(reply.statusCode()).setBody(new Buffer().write(reply.body()));
			reply.headers().map().forEach((name, values) -> {
				if (name.startsWith("firebolt-")) {
					values.forEach(value -> response.addHeader(name, value));
				}
			});
			return response;
		}

		private HttpResponse<byte[]> forward(RecordedRequest request, byte[] body) throws InterruptedException {
			HttpRequest.Builder forwarded = HttpRequest.newBuilder(URI.create(CORE_URL + request.getPath()))
					.version(HttpClient.Version.HTTP_1_1)
					.POST(HttpRequest.BodyPublishers.ofByteArray(body));
			for (String name : new String[] {"Content-Type", "Firebolt-Protocol-Version"}) {
				if (request.getHeader(name) != null) {
					forwarded.header(name, request.getHeader(name));
				}
			}
			try {
				return core.send(forwarded.build(), HttpResponse.BodyHandlers.ofByteArray());
			} catch (IOException e) {
				throw new IllegalStateException("Could not forward the request to Core", e);
			}
		}

		@Override
		public void close() throws IOException {
			server.close();
		}
	}
}
