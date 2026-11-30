package com.firebolt.jdbc.client.authentication;

import com.firebolt.jdbc.client.FireboltClient;
import com.firebolt.jdbc.connection.FireboltConnection;
import com.firebolt.jdbc.exception.ExceptionType;
import com.firebolt.jdbc.exception.FireboltException;
import java.util.Optional;
import lombok.CustomLog;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;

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
     * Returns the discovery document served at {@code origin}, or empty when it cannot be fetched or is not a
     * Firebolt v1 document. Engines released before local authentication do not serve it (404), so a failure here
     * must not fail the connection: the caller keeps its pre-authentication behavior and sends no credentials.
     *
     * @param origin the engine origin, {@code <scheme>://<host>:<port>}
     */
    public Optional<FireboltDiscoveryDocument> fetch(String origin) {
        String uri = origin + DISCOVERY_PATH;
        Request request = new Request.Builder().url(uri).header("Accept", "application/json").get().build();
        try (Response response = execute(request, origin)) {
            FireboltDiscoveryDocument document = jsonToObject(getResponseAsString(response), FireboltDiscoveryDocument.class);
            if (document == null || !document.isRecognized()) {
                log.warn("{} is not a Firebolt discovery document. Connecting without authentication.", uri);
                return Optional.empty();
            }
            return Optional.of(document);
        } catch (FireboltException e) {
            if (e.getType() == ExceptionType.RESOURCE_NOT_FOUND) {
                // Expected for every connection to an engine without local authentication: keep it out of WARN.
                log.debug("{} is not served by this engine. Connecting without authentication.", uri);
            } else {
                log.warn("Could not fetch {} ({}). Connecting without authentication.", uri, e.getMessage());
            }
            return Optional.empty();
        } catch (Exception e) {
            log.warn("Could not fetch {} ({}). Connecting without authentication.", uri, e.getMessage());
            return Optional.empty();
        }
    }
}
