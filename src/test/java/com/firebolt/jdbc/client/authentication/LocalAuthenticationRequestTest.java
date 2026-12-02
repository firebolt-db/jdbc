package com.firebolt.jdbc.client.authentication;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;

import org.junit.jupiter.api.Test;

import okio.Buffer;

class LocalAuthenticationRequestTest {

	@Test
	void shouldSendClientCredentialsGrantWithResource() throws IOException {
		LocalAuthenticationRequest request = new LocalAuthenticationRequest("alice", "secret",
				"https://engine:443/oauth/token", "https://firebolt.io/instance/01HZ");
		Buffer buffer = new Buffer();
		request.getRequestBody().writeTo(buffer);

		assertEquals("grant_type=client_credentials&client_id=alice&client_secret=secret&resource=https%3A%2F%2Ffirebolt.io%2Finstance%2F01HZ",
				buffer.readUtf8());
		assertEquals("https://engine:443/oauth/token", request.getUri());
	}

	@Test
	void shouldFormEncodeSpecialCharactersInCredentials() throws IOException {
		LocalAuthenticationRequest request = new LocalAuthenticationRequest("al ice", "p&ss=w+rd%", "https://engine:443/oauth/token", "r");
		Buffer buffer = new Buffer();
		request.getRequestBody().writeTo(buffer);

		assertEquals("grant_type=client_credentials&client_id=al%20ice&client_secret=p%26ss%3Dw%2Brd%25&resource=r", buffer.readUtf8());
	}
}
