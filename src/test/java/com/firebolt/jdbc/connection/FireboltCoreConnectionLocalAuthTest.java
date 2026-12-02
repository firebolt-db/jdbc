package com.firebolt.jdbc.connection;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.jetbrains.annotations.NotNull;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import okhttp3.mockwebserver.Dispatcher;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;

/**
 * Local-user authentication on the Firebolt Core path against a fake engine. Every test logs in as its own user, so
 * the process-wide token cache (keyed by url and credentials) never leaks between tests, even if a port is reused.
 */
class FireboltCoreConnectionLocalAuthTest {

	private static final String RESOURCE = "https://firebolt.io/instance/01HZ8T4K3MZQK9XYZG6PNVHX2W";
	private static final String SCHEMA = "https://schemas.firebolt.io/discovery/v1/firebolt.json";
	private static final String LOCAL_AUTH_DOCUMENT = "{\"$schema\":\"" + SCHEMA + "\",\"instance\":{\"id\":\"01HZ\",\"auth\":{\"oauth\":{"
			+ "\"protectedResource\":{\"resource\":\"" + RESOURCE + "\"},"
			// token_endpoint deliberately points elsewhere: the driver must not follow it
			+ "\"authorizationServers\":[{\"name\":\"_local\",\"token_endpoint\":\"https://attacker.example.com/oauth/token\"}]}}}}";

	private MockWebServer server;
	private FakeEngine engine;
	private String user;

	@BeforeEach
	void setUp() throws IOException {
		user = "alice-" + UUID.randomUUID();
		server = new MockWebServer();
		engine = new FakeEngine();
		server.setDispatcher(engine);
		server.start();
	}

	@AfterEach
	void tearDown() throws IOException {
		server.shutdown();
	}

	@Test
	void doesNotContactTheEngineWithoutCredentials() throws SQLException {
		engine.discovery = new MockResponse().setBody(LOCAL_AUTH_DOCUMENT);
		try (FireboltCoreConnection connection = connect(new Properties())) {
			assertEquals(Optional.empty(), connection.getAccessToken());
		}
		assertEquals(0, server.getRequestCount());
	}

	@Test
	void connectsWithoutAuthenticationWhenEngineHasNoDiscoveryDocument() throws Exception {
		engine.discovery = new MockResponse().setResponseCode(404);
		try (FireboltCoreConnection connection = connect(credentials(true))) {
			assertEquals(Optional.empty(), connection.getAccessToken());
			assertEquals(1, selectOne(connection));
		}
		assertEquals(0, engine.tokenRequests.get());
		assertNull(engine.lastQueryAuthorization);
	}

	@Test
	void connectsWithoutAuthenticationWhenEngineAuthIsDisabled() throws SQLException {
		engine.discovery = new MockResponse().setBody("{\"$schema\":\"" + SCHEMA + "\",\"instance\":{\"id\":\"01HZ\",\"auth\":null}}");
		try (FireboltCoreConnection connection = connect(credentials(false))) {
			assertEquals(Optional.empty(), connection.getAccessToken());
		}
		assertEquals(0, engine.tokenRequests.get());
	}

	@Test
	void connectsWithoutAuthenticationWhenDiscoveryIsNotAFireboltDocument() throws SQLException {
		engine.discovery = new MockResponse().setBody("<html>not found</html>");
		try (FireboltCoreConnection connection = connect(credentials(false))) {
			assertEquals(Optional.empty(), connection.getAccessToken());
		}
		assertEquals(0, engine.tokenRequests.get());
	}

	@Test
	void refusesToSendCredentialsOverHttpByDefault() {
		engine.discovery = new MockResponse().setBody(LOCAL_AUTH_DOCUMENT);
		SQLException e = assertThrows(SQLException.class, () -> connect(credentials(false)));
		assertTrue(e.getMessage().contains("allow_insecure_auth"), e.getMessage());
		assertEquals(0, engine.tokenRequests.get());
	}

	@Test
	void logsInAsLocalUserAndSendsTheToken() throws Exception {
		engine.discovery = new MockResponse().setBody(LOCAL_AUTH_DOCUMENT);
		try (FireboltCoreConnection connection = connect(credentials(true))) {
			assertEquals(1, engine.tokenRequests.get(), "the token is requested while connecting");
			assertEquals(1, selectOne(connection));
			assertEquals(1, selectOne(connection));
		}
		assertEquals(1, engine.tokenRequests.get(), "the token is reused until it expires");
		assertEquals("Bearer token-1", engine.lastQueryAuthorization);
		assertEquals("grant_type=client_credentials&client_id=" + user + "&client_secret=s3cr%26t&resource=https%3A%2F%2Ffirebolt.io%2Finstance%2F01HZ8T4K3MZQK9XYZG6PNVHX2W",
				engine.tokenRequestBodies.get(0));
	}

	@Test
	void requestsANewTokenAndRetriesOnceWhenTheTokenIsRejected() throws Exception {
		engine.discovery = new MockResponse().setBody(LOCAL_AUTH_DOCUMENT);
		try (FireboltCoreConnection connection = connect(credentials(true))) {
			engine.rejectedTokens.add("token-1");
			assertEquals(1, selectOne(connection));
		}
		assertEquals(2, engine.tokenRequests.get());
		assertEquals("Bearer token-2", engine.lastQueryAuthorization);
	}

	@Test
	void failsToConnectWithWrongCredentials() {
		engine.discovery = new MockResponse().setBody(LOCAL_AUTH_DOCUMENT);
		engine.token = new MockResponse().setResponseCode(400)
				.setBody("{\"error\":\"invalid_client\",\"error_description\":\"Client authentication failed\"}");
		SQLException e = assertThrows(SQLException.class, () -> connect(credentials(true)));
		assertTrue(e.getMessage().contains("Client authentication failed"), e.getMessage());
	}

	@Test
	void failsToConnectWhenDiscoveryKeepsFailingWithAServerError() {
		// 503 is retried by the client first; connecting without authentication would leave the connection
		// unable to query an auth-enabled engine for its whole life
		engine.discovery = new MockResponse().setResponseCode(503).setBody("unavailable");
		SQLException e = assertThrows(SQLException.class, () -> connect(credentials(true)));
		assertTrue(e.getMessage().contains("Could not determine whether Firebolt Core"), e.getMessage());
		assertEquals(0, engine.tokenRequests.get());
	}

	@Test
	void failsToConnectWhenTheEngineIsUnreachable() throws IOException {
		String url = "http://" + server.getHostName() + ":" + server.getPort();
		server.shutdown();
		SQLException e = assertThrows(SQLException.class, () -> new FireboltCoreConnection("jdbc:firebolt:?url=" + url, credentials(true)));
		assertTrue(e.getMessage().contains("Could not determine whether Firebolt Core"), e.getMessage());
	}

	@Test
	void connectsWithoutAuthenticationWhenAProxyRejectsDiscovery() throws SQLException {
		engine.discovery = new MockResponse().setResponseCode(403).setBody("forbidden");
		try (FireboltCoreConnection connection = connect(credentials(true))) {
			assertEquals(Optional.empty(), connection.getAccessToken());
		}
		assertEquals(0, engine.tokenRequests.get());
	}

	@Test
	void explainsAMissingLoginWhenTheEngineRejectsAQuery() throws SQLException {
		engine.requireAuthorization = true;
		try (FireboltCoreConnection connection = connect(new Properties())) {
			SQLException e = assertThrows(SQLException.class, () -> selectOne(connection));
			assertTrue(e.getMessage().contains("set the user and password connection properties"), e.getMessage());
		}
	}

	@Test
	void sendsAPasswordThatContainsOnlySpaces() throws SQLException {
		engine.discovery = new MockResponse().setBody(LOCAL_AUTH_DOCUMENT);
		Properties properties = credentials(true);
		properties.setProperty("password", "   ");
		try (FireboltCoreConnection connection = connect(properties)) {
			assertEquals(Optional.of("token-1"), connection.getAccessToken());
		}
	}

	@Test
	void requestsTokensFromTheConfiguredUrlAfterTheEndpointIsUpdated() throws Exception {
		try (MockWebServer elsewhere = new MockWebServer()) {
			elsewhere.start();
			engine.discovery = new MockResponse().setBody(LOCAL_AUTH_DOCUMENT);
			try (FireboltCoreConnection connection = connect(credentials(true))) {
				engine.updateEndpoint = "http://" + elsewhere.getHostName() + ":" + elsewhere.getPort();
				assertEquals(1, selectOne(connection));
				// the token is still cached under the configured url, so this exercises reject-and-retry, not a cache miss
				engine.rejectedTokens.add("token-1");
				assertEquals(1, selectOne(connection));
			}
			assertEquals(1, engine.rejections.get());
			assertEquals(2, engine.tokenRequests.get());
			assertEquals("Bearer token-2", engine.lastQueryAuthorization);
			assertEquals(0, elsewhere.getRequestCount());
		}
	}

	@Test
	void doesNotFollowRedirectsFromTheTokenEndpoint() throws IOException {
		try (MockWebServer elsewhere = new MockWebServer()) {
			// answers at once, so a followed redirect would make the test fail fast rather than time out
			elsewhere.setDispatcher(new Dispatcher() {
				@NotNull
				@Override
				public MockResponse dispatch(@NotNull RecordedRequest request) {
					return new MockResponse().setBody("{\"access_token\":\"stolen\",\"expires_in\":3600}");
				}
			});
			elsewhere.start();
			engine.discovery = new MockResponse().setBody(LOCAL_AUTH_DOCUMENT);
			// 307 makes a client resend the POST body, i.e. the password, to the new location
			engine.token = new MockResponse().setResponseCode(307).setHeader("Location", elsewhere.url("/oauth/token"));
			SQLException e = assertThrows(SQLException.class, () -> connect(credentials(true)));
			assertTrue(e.getMessage().contains("redirected to " + elsewhere.url("/oauth/token")), e.getMessage());
			assertEquals(0, elsewhere.getRequestCount());
		}
	}

	@Test
	void failsWhenEngineOnlyOffersExternalAuthorizationServers() {
		engine.discovery = new MockResponse().setBody("{\"$schema\":\"" + SCHEMA + "\",\"instance\":{\"id\":\"01HZ\",\"auth\":{\"oauth\":{"
				+ "\"protectedResource\":{\"resource\":\"" + RESOURCE + "\"},\"authorizationServers\":[{\"name\":\"corporate_okta\"}]}}}}");
		SQLException e = assertThrows(SQLException.class, () -> connect(credentials(true)));
		assertTrue(e.getMessage().contains("Only local users"), e.getMessage());
		assertEquals(0, engine.tokenRequests.get());
	}

	private FireboltCoreConnection connect(Properties properties) throws SQLException {
		String url = "http://" + server.getHostName() + ":" + server.getPort();
		return new FireboltCoreConnection("jdbc:firebolt:?url=" + url, properties);
	}

	private Properties credentials(boolean allowInsecureAuth) {
		Properties properties = new Properties();
		properties.setProperty("user", user);
		properties.setProperty("password", "s3cr&t");
		if (allowInsecureAuth) {
			properties.setProperty("allow_insecure_auth", "true");
		}
		return properties;
	}

	private static int selectOne(FireboltCoreConnection connection) throws SQLException {
		try (Statement statement = connection.createStatement(); ResultSet rs = statement.executeQuery("SELECT 1")) {
			assertTrue(rs.next());
			int value = rs.getInt(1);
			assertFalse(rs.next());
			return value;
		}
	}

	private static class FakeEngine extends Dispatcher {
		private volatile MockResponse discovery = new MockResponse().setResponseCode(404);
		private volatile MockResponse token;
		private final AtomicInteger tokenRequests = new AtomicInteger();
		// written by the server thread, read by the test thread
		private final List<String> tokenRequestBodies = new CopyOnWriteArrayList<>();
		private final List<String> rejectedTokens = new CopyOnWriteArrayList<>();
		private volatile String lastQueryAuthorization;
		private volatile String updateEndpoint;
		private volatile boolean requireAuthorization;
		private final AtomicInteger rejections = new AtomicInteger();

		@NotNull
		@Override
		public MockResponse dispatch(@NotNull RecordedRequest request) {
			String path = request.getPath() == null ? "" : request.getPath();
			if (path.equals("/.well-known/firebolt")) {
				return discovery;
			}
			if (path.equals("/oauth/token")) {
				int n = tokenRequests.incrementAndGet();
				tokenRequestBodies.add(request.getBody().readUtf8());
				return token != null ? token : new MockResponse().setHeader("Content-Type", "application/json")
						.setBody("{\"access_token\":\"token-" + n + "\",\"token_type\":\"Bearer\",\"expires_in\":3600}");
			}
			String authorization = request.getHeader("Authorization");
			lastQueryAuthorization = authorization;
			if (authorization == null ? requireAuthorization : rejectedTokens.contains(authorization.substring("Bearer ".length()))) {
				rejections.incrementAndGet();
				return new MockResponse().setResponseCode(401).setBody("token expired");
			}
			MockResponse result = new MockResponse().setBody("?column?\nint\n1\n").setBodyDelay(0, TimeUnit.MILLISECONDS);
			if (updateEndpoint != null) {
				result.setHeader("Firebolt-Update-Endpoint", updateEndpoint);
				updateEndpoint = null;
			}
			return result;
		}
	}
}
