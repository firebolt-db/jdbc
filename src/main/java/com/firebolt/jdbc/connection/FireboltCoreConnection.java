package com.firebolt.jdbc.connection;

import com.firebolt.jdbc.FireboltBackendType;
import com.firebolt.jdbc.client.authentication.FireboltAuthenticationClient;
import com.firebolt.jdbc.client.authentication.FireboltDiscoveryClient;
import com.firebolt.jdbc.client.authentication.FireboltDiscoveryDocument;
import com.firebolt.jdbc.client.authentication.LocalAuthenticationClient;
import com.firebolt.jdbc.connection.settings.FireboltProperties;
import com.firebolt.jdbc.exception.FireboltException;
import com.firebolt.jdbc.metadata.FireboltDatabaseMetadata;
import com.firebolt.jdbc.service.FireboltAuthenticationService;
import com.firebolt.jdbc.service.FireboltStatementService;
import com.firebolt.jdbc.type.ParserVersion;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.sql.DatabaseMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import lombok.CustomLog;
import okhttp3.OkHttpClient;
import org.apache.commons.lang3.StringUtils;
import org.jetbrains.annotations.TestOnly;

import static java.lang.String.format;

@CustomLog
public class FireboltCoreConnection extends FireboltConnection {

    private static final String PROTOCOL_VERSION = "2.4";

    private final FireboltDiscoveryClient discoveryClient;
    // Set only when the engine's discovery document reports that authentication is enabled; null means no credentials
    // or tokens are sent, which is the behavior for engines without local authentication.
    private String localAuthResource;

    public FireboltCoreConnection(String url, Properties connectionSettings) throws SQLException {
        super(url, connectionSettings, PROTOCOL_VERSION, ParserVersion.CURRENT);
        this.discoveryClient = new FireboltDiscoveryClient(withoutRedirects(getHttpClient(loginProperties)), this, loginProperties.getUserDrivers(), loginProperties.getUserClients());
        connect();
    }

    /**
     * Test-only constructor that allows injection of FireboltStatementService for mocking
     * @param url the connection URL
     * @param connectionSettings connection properties
     * @param fireboltAuthenticationService authentication service (can be null for core)
     * @param fireboltStatementService statement service to inject
     * @throws SQLException if connection fails
     */
    @TestOnly
    protected FireboltCoreConnection(String url, Properties connectionSettings,
                                   FireboltAuthenticationService fireboltAuthenticationService,
                                   FireboltStatementService fireboltStatementService) throws SQLException {
        super(url, connectionSettings, fireboltAuthenticationService, fireboltStatementService, PROTOCOL_VERSION, ParserVersion.CURRENT);
        this.discoveryClient = new FireboltDiscoveryClient(withoutRedirects(getHttpClient(loginProperties)), this, loginProperties.getUserDrivers(), loginProperties.getUserClients());
        connect();
    }

    @Override
    protected void authenticate() throws SQLException {
        // When running firebolt core the login properties are the session properties
        sessionProperties = loginProperties;

        // StatementClientImpl expects the URI creation to use host/port and isSsl. So set these values from the URL
        try {
            URI uri = new URI(sessionProperties.getUrl());

            sessionProperties = sessionProperties.toBuilder()
                    .host(uri.getHost())
                    .port(uri.getPort())
                    .ssl(uri.getScheme().startsWith("https"))
                    .build();

            // the constructor sets the httpConnectionUrl, but it checks the host and port. For Core the httpConnectionUrl should be the url parameter.
            this.httpConnectionUrl = sessionProperties.getUrl();

            authenticateWithLocalUserIfRequired();

            // need to validate if the database exists after we set the session properties since we need to make a call to the backend
            validateDatabaseIfNeeded();

        } catch (URISyntaxException e) {
            // this should not happen as we had validate the url already validated
            throw new SQLException("Invalid url: " + sessionProperties.getUrl());
        }
    }

    /**
     * Logs in as a local user when the engine requires it. Engines that do not serve a discovery document, or report
     * authentication as disabled, are used without credentials exactly as before local authentication existed:
     * the username and password are only sent after the engine has advertised its embedded authorization server.
     */
    private void authenticateWithLocalUserIfRequired() throws SQLException {
        // No discovery request without credentials, so connections that never needed one are unchanged; if the engine
        // does require authentication, getUnauthorizedHint() explains the resulting 401.
        if (!hasCredentials()) {
            return;
        }
        Optional<FireboltDiscoveryDocument> discovery = discoveryClient.fetch(LocalAuthenticationClient.getOrigin(httpConnectionUrl));
        if (discovery.isEmpty() || !discovery.get().isAuthEnabled()) {
            log.debug("Firebolt Core at {} does not require authentication. The username and password are not used.", httpConnectionUrl);
            return;
        }
        FireboltDiscoveryDocument document = discovery.get();
        if (!document.isLocalAuthorizationServerAdvertised() || StringUtils.isBlank(document.getResource())) {
            throw new FireboltException(format("Firebolt Core at %s requires authentication that this driver does not support. Only local users (username and password) are supported.", httpConnectionUrl));
        }
        if (!sessionProperties.isSsl()) {
            if (!loginProperties.isAllowInsecureAuth()) {
                throw new FireboltException(format("Firebolt Core at %s requires authentication, but the url uses http://. Use an https:// url so the password and access token are encrypted, or set allow_insecure_auth=true to send them unencrypted.", httpConnectionUrl));
            }
            log.warn("Sending credentials for Firebolt Core at {} over unencrypted http because allow_insecure_auth is set.", httpConnectionUrl);
        }
        localAuthResource = document.getResource();
        // Log in now so wrong credentials fail the connection rather than the first query.
        getAccessToken();
    }

    private boolean hasCredentials() {
        // Only the username is checked for blanks: a password may legitimately contain only spaces.
        return StringUtils.isNotBlank(loginProperties.getPrincipal()) && StringUtils.isNotEmpty(loginProperties.getSecret());
    }

    /**
     * Tokens come from the configured url (see LocalAuthenticationClient), so they are cached and evicted under it
     * too, rather than under the endpoint that a Firebolt-Update-Endpoint response header can change.
     */
    @Override
    protected String getTokenCacheUrl() {
        return loginProperties.getUrl();
    }

    @Override
    public Optional<String> getUnauthorizedHint() {
        if (localAuthResource != null) {
            return Optional.empty();
        }
        if (!hasCredentials()) {
            return Optional.of("No credentials were sent. If this engine requires authentication, set the user and password connection properties of a local user.");
        }
        return Optional.of(format("No credentials were sent: when the connection was opened, %s did not report that authentication is required.", LocalAuthenticationClient.getOrigin(loginProperties.getUrl()) + "/.well-known/firebolt"));
    }

    @Override
    protected DatabaseMetaData retrieveMetaData() {
        return new FireboltDatabaseMetadata(getEndpoint(), this);
    }

    /**
     * If database is passed in, then make sure that the database exists, by calling a use database
     */
    private void validateDatabaseIfNeeded() throws SQLException {
        String database = loginProperties.getDatabase();
        if (StringUtils.isNotBlank(database)) {
            log.debug("Validating the database {} exists.", database);

            try (Statement statement = this.createStatement()) {
                statement.executeUpdate(String.format("USE DATABASE \"%s\"", database));
            }
        }
    }

    /**
     * For firebolt core the required parameters are:
     * - url - in the form of: <protocol>://<host>:<port>
     */
    @Override
    protected void validateConnectionParameters() throws SQLException {
        String url = loginProperties.getUrl();
        if (StringUtils.isBlank(url)) {
            throw new SQLException("Url is required for firebolt core");
        }

        try {
            if (!url.startsWith("http://") && !url.startsWith("https://")) {
                throw new SQLException("Invalid URL format. URL must be in the form: <protocol>://<host>:<port>. You did not pass in the protocol. It has to be either http or https.");
            }

            URL fireboltCoreUrl = new URL(url);
            String host = fireboltCoreUrl.getHost();
            int port = fireboltCoreUrl.getPort();

            if (StringUtils.isEmpty(host)) {
                throw new SQLException("Invalid URL format. URL must be in the form: <protocol>://<host>:<port>. You did not pass in the protocol or the host");
            }

            // Validate hostname length (RFC limit is 253 characters for FQDN)
            if (host.length() > 253) {
                throw new SQLException("Invalid URL format. URL must be in the form: <protocol>://<host>:<port>. The hostname is too long (maximum 253 characters).");
            }

            // Validate each label (part between dots) is not longer than 63 characters
            String[] labels = host.split("\\.");
            for (String label : labels) {
                if (label.length() > 63) {
                    throw new SQLException("Invalid URL format. URL must be in the form: <protocol>://<host>:<port>. Each part of the hostname between dots must be 63 characters or less.");
                }
            }

            // Validate port range
            if (port == -1) {
                throw new SQLException("Invalid URL format. URL must be in the form: <protocol>://<host>:<port>. You must specify the port.");
            }
            if (port <= 0 || port > 65535) {
                throw new SQLException("Invalid URL format. URL must be in the form: <protocol>://<host>:<port>. The port value should be a positive integer between 1 and 65535. You have the port as:" + port);
            }

        } catch (MalformedURLException e) {
            throw new SQLException("Invalid URL format. URL must be in the form: <protocol>://<host>:<port>. "+e.getMessage());
        }
    }

    @Override
    protected void prepareInternalRequestValidationConnection(Map<String, String> runtimeProperties) {
        // do not add the auto_start_stop_control as for core this is not supported
    }


    @Override
    protected FireboltAuthenticationClient createFireboltAuthenticationClient(OkHttpClient httpClient) {
        // Called from the superclass constructor: the url (validated later in connect()) and the resource (set by
        // discovery) are read lazily, when a token is requested.
        return new LocalAuthenticationClient(withoutRedirects(httpClient), this, loginProperties.getUserDrivers(), loginProperties.getUserClients(),
                loginProperties::getUrl, () -> localAuthResource);
    }

    /**
     * Login and discovery must reach only the configured origin: a followed redirect (307/308 keeps the POST body)
     * would send the password to whatever url the response names, including a plain http one.
     */
    private static OkHttpClient withoutRedirects(OkHttpClient httpClient) {
        return httpClient.newBuilder().followRedirects(false).followSslRedirects(false).build();
    }

    /**
     * Without local authentication no token is sent. Otherwise the token is cached until shortly before it expires
     * and re-requested with the same credentials (the engine issues no refresh tokens); a 401 evicts it and the
     * statement is retried once with a new one.
     */
    @Override
    protected Optional<String> getAccessToken(FireboltProperties fireboltProperties) throws SQLException {
        return localAuthResource == null ? Optional.empty() : super.getAccessToken(fireboltProperties);
    }

    @Override
    public Optional<String> getConnectionUserAgentHeader() {
        return Optional.empty();
    }

    @Override
    public FireboltBackendType getBackendType() {
        return FireboltBackendType.FIREBOLT_CORE;
    }

    @Override
    protected boolean isConnectionCachingEnabled() {
        return false;
    }

	@Override
	public int getInfraVersion() {
		return 2;
	}
}