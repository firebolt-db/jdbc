package com.firebolt.jdbc.client.authentication;

import okhttp3.FormBody;
import okhttp3.RequestBody;

/**
 * OAuth 2.0 {@code client_credentials} request to the embedded authorization server ({@code _local}) of a
 * self-managed Firebolt engine. The local username is sent as {@code client_id} and the password as
 * {@code client_secret}. The engine rejects requests without a {@code resource} that matches its audience (RFC 8707).
 */
public class LocalAuthenticationRequest implements AuthenticationRequest {

    private static final String GRANT_TYPE_FIELD_NAME = "grant_type";
    private static final String GRANT_TYPE_FIELD_VALUE = "client_credentials";
    private static final String CLIENT_ID_FIELD_NAME = "client_id";
    private static final String CLIENT_SECRET_FIELD_NAME = "client_secret";
    private static final String RESOURCE_FIELD_NAME = "resource";

    private final String username;
    private final String password;
    private final String tokenEndpoint;
    private final String resource;

    public LocalAuthenticationRequest(String username, String password, String tokenEndpoint, String resource) {
        this.username = username;
        this.password = password;
        this.tokenEndpoint = tokenEndpoint;
        this.resource = resource;
    }

    @Override
    public RequestBody getRequestBody() {
        // add() form-encodes the values: user-chosen passwords may contain '&', '=', '+' or '%'.
        return new FormBody.Builder()
                .add(GRANT_TYPE_FIELD_NAME, GRANT_TYPE_FIELD_VALUE)
                .add(CLIENT_ID_FIELD_NAME, username)
                .add(CLIENT_SECRET_FIELD_NAME, password)
                .add(RESOURCE_FIELD_NAME, resource)
                .build();
    }

    @Override
    public String getUri() {
        return tokenEndpoint;
    }
}
