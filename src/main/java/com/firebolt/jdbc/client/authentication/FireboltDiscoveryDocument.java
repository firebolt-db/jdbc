package com.firebolt.jdbc.client.authentication;

import java.util.Optional;
import org.json.JSONArray;
import org.json.JSONObject;

/**
 * The parts of a self-managed engine's {@code /.well-known/firebolt} document that the driver uses for local
 * authentication. Other authorization servers (OIDC providers) are ignored: the driver only supports {@code _local}.
 */
public class FireboltDiscoveryDocument {

    static final String SCHEMA_V1_PREFIX = "https://schemas.firebolt.io/discovery/v1/";
    static final String LOCAL_AUTHORIZATION_SERVER = "_local";

    private final boolean recognized;
    private final boolean authEnabled;
    private final boolean localAuthorizationServerAdvertised;
    private final String resource;

    FireboltDiscoveryDocument(JSONObject json) {
        // A 200 response without the v1 schema (an older engine's catch-all, a proxy page, a future schema) is not
        // something we can interpret, so it is treated like a missing document.
        recognized = json.optString("$schema", "").startsWith(SCHEMA_V1_PREFIX) && json.optJSONObject("instance") != null;
        JSONObject instance = json.optJSONObject("instance");
        authEnabled = recognized && !instance.isNull("auth");
        JSONObject oauth = authEnabled ? Optional.ofNullable(instance.optJSONObject("auth")).map(a -> a.optJSONObject("oauth")).orElse(null) : null;
        localAuthorizationServerAdvertised = oauth != null && advertisesLocalServer(oauth.optJSONArray("authorizationServers"));
        resource = Optional.ofNullable(oauth).map(o -> o.optJSONObject("protectedResource"))
                .map(p -> p.optString("resource", null)).orElse(null);
    }

    private static boolean advertisesLocalServer(JSONArray servers) {
        if (servers == null) {
            return false;
        }
        for (int i = 0; i < servers.length(); i++) {
            JSONObject server = servers.optJSONObject(i);
            if (server != null && LOCAL_AUTHORIZATION_SERVER.equals(server.optString("name", null))) {
                return true;
            }
        }
        return false;
    }

    /** True when the document is a Firebolt v1 discovery document. */
    public boolean isRecognized() {
        return recognized;
    }

    /** True when the engine requires authentication ({@code instance.auth} is not null). */
    public boolean isAuthEnabled() {
        return authEnabled;
    }

    public boolean isLocalAuthorizationServerAdvertised() {
        return localAuthorizationServerAdvertised;
    }

    /** The RFC 8707 resource (token audience) of the instance, or null when not advertised. */
    public String getResource() {
        return resource;
    }
}
