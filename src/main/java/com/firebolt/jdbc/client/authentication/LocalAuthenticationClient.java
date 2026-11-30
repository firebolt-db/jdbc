package com.firebolt.jdbc.client.authentication;

import com.firebolt.jdbc.connection.FireboltConnection;
import com.firebolt.jdbc.exception.FireboltException;
import java.io.IOException;
import java.net.URI;
import java.sql.SQLException;
import java.util.function.Supplier;

import static java.lang.String.format;
import okhttp3.OkHttpClient;
import okhttp3.Response;
import org.json.JSONException;
import org.json.JSONObject;

/**
 * Obtains access tokens from the embedded authorization server ({@code _local}) of a self-managed Firebolt engine.
 */
public class LocalAuthenticationClient extends FireboltAuthenticationClient {

    private static final String TOKEN_PATH = "/oauth/token";
    private static final long MAX_ERROR_BODY_BYTES = 4096;

    private final Supplier<String> configuredUrl;
    private final Supplier<String> resource;

    /**
     * @param configuredUrl supplies the url the user configured; the token endpoint is always derived from it
     * @param resource supplies the instance's RFC 8707 resource, known only after discovery
     */
    public LocalAuthenticationClient(OkHttpClient httpClient, FireboltConnection connection, String customDrivers,
                                     String customClients, Supplier<String> configuredUrl, Supplier<String> resource) {
        super(httpClient, connection, customDrivers, customClients);
        this.configuredUrl = configuredUrl;
        this.resource = resource;
    }

    /**
     * Returns {@code <scheme>://<host>:<port>} of the configured url. Both the token endpoint and the discovery
     * document are resolved against it; the token endpoint advertised by the engine is never used, so a host
     * cannot redirect the password to another server.
     */
    public static String getOrigin(String url) {
        URI uri = URI.create(url);
        return uri.getScheme() + "://" + uri.getHost() + ":" + uri.getPort();
    }

    /**
     * {@code host} is ignored: it is the connection's current endpoint, which a {@code Firebolt-Update-Endpoint}
     * response header can change, and the password must only go to the configured url.
     */
    @Override
    protected AuthenticationRequest getAuthenticationRequest(String username, String password, String host, String environment) {
        return new LocalAuthenticationRequest(username, password, getOrigin(configuredUrl.get()) + TOKEN_PATH, resource.get());
    }

    /**
     * The token endpoint answers errors in the OAuth 2.0 format ({@code error}, {@code error_description}), which the
     * generic query-error parsing does not understand; surface them so a wrong password is reported as such.
     * Redirects are not followed (see FireboltCoreConnection), so name the target to make a proxy misconfiguration visible.
     */
    @Override
    protected void validateResponse(String host, Response response, Boolean isCompress) throws SQLException {
        if (response.isRedirect()) {
            String message = format("The token endpoint %s redirected to %s (HTTP %d). Redirects are not followed when logging in; configure the url of the engine itself.",
                    response.request().url(), response.header("Location"), response.code());
            throw new FireboltException(message, response.code(), message);
        }
        if (!response.isSuccessful()) {
            String oauthError = readOAuthError(response);
            if (oauthError != null) {
                throw new FireboltException(oauthError, response.code(), oauthError);
            }
        }
        super.validateResponse(host, response, isCompress);
    }

    private static String readOAuthError(Response response) {
        try {
            JSONObject json = new JSONObject(response.peekBody(MAX_ERROR_BODY_BYTES).string());
            String error = json.optString("error", null);
            if (error == null) {
                return null;
            }
            String description = json.optString("error_description", null);
            return description == null ? error : error + ": " + description;
        } catch (IOException | JSONException e) {
            return null;
        }
    }
}
