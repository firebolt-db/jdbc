package com.firebolt.jdbc.client.authentication;

import com.firebolt.jdbc.client.FireboltClient;
import com.firebolt.jdbc.connection.FireboltConnection;
import com.firebolt.jdbc.exception.FireboltException;
import java.io.IOException;
import java.sql.SQLException;
import java.util.Optional;
import lombok.CustomLog;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;

import static java.lang.String.format;
import static java.net.HttpURLConnection.HTTP_INTERNAL_ERROR;
import static java.net.HttpURLConnection.HTTP_NOT_FOUND;

/**
 * Fetches the unauthenticated {@code /.well-known/firebolt} discovery document of a self-managed engine.
 */
@CustomLog
public class FireboltDiscoveryClient extends FireboltClient {

    private static final String DISCOVERY_PATH = "/.well-known/firebolt";

    public FireboltDiscoveryClient(OkHttpClient httpClient, FireboltConnection connection, String customDrivers, String customClients) {
        super(httpClient, connection, customDrivers, customClients);
    }

    /**
     * Returns the discovery document served at {@code origin}, or empty when the engine has none to offer.
     * <ul>
     *     <li>Empty for a 404 (engines released before local authentication), any other 3xx/4xx (for example a proxy
     *     that only forwards queries) and a 200 that is not a Firebolt v1 document: these engines worked without
     *     credentials before, so the caller keeps doing that.</li>
     *     <li>Throws for a 5xx (after the client's retries) and for network, timeout or TLS errors. The answer is then
     *     unknown, and connecting without authentication would leave an auth-enabled engine's connection unable to
     *     run any query for its whole life.</li>
     * </ul>
     *
     * @param origin the engine origin, {@code <scheme>://<host>:<port>}
     */
    public Optional<FireboltDiscoveryDocument> fetch(String origin) throws SQLException {
        String uri = origin + DISCOVERY_PATH;
        Request request = new Request.Builder().url(uri).header("Accept", "application/json").get().build();
        try (Response response = execute(request, origin)) {
            int status = response.code();
            if (status >= HTTP_INTERNAL_ERROR) {
                throw new FireboltException(format("Could not determine whether Firebolt Core at %s requires authentication: %s returned HTTP %d.", origin, uri, status), status);
            }
            if (!response.isSuccessful()) {
                if (status == HTTP_NOT_FOUND) {
                    // Expected for every connection to an engine without local authentication: keep it out of WARN.
                    log.debug("{} is not served by this engine. Connecting without authentication.", uri);
                } else {
                    log.warn("{} returned HTTP {}. Connecting without authentication.", uri, status);
                }
                return Optional.empty();
            }
            String body = getResponseAsString(response);
            Optional<FireboltDiscoveryDocument> document = parse(body).filter(FireboltDiscoveryDocument::isRecognized);
            if (document.isEmpty()) {
                log.warn("{} is not a Firebolt discovery document. Connecting without authentication.", uri);
            }
            return document;
        } catch (IOException e) {
            throw new FireboltException(format("Could not determine whether Firebolt Core at %s requires authentication: %s", origin, e.getMessage()), e);
        }
    }

    private Optional<FireboltDiscoveryDocument> parse(String body) {
        try {
            return Optional.ofNullable(jsonToObject(body, FireboltDiscoveryDocument.class));
        } catch (IOException e) {
            return Optional.empty(); // not JSON
        }
    }

    /**
     * {@link #fetch(String)} classifies every status itself; the generic handling would turn a 401/403 from a proxy
     * into evicting the connection's cached tokens.
     */
    @Override
    protected void validateResponse(String host, Response response, Boolean isCompress) {
        // intentionally empty
    }
}
