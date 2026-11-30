package com.firebolt.jdbc.client.authentication;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.json.JSONObject;
import org.junit.jupiter.api.Test;

class FireboltDiscoveryDocumentTest {

	private static final String SCHEMA = "https://schemas.firebolt.io/discovery/v1/firebolt.json";
	private static final String RESOURCE = "https://firebolt.io/instance/01HZ8T4K3MZQK9XYZG6PNVHX2W";

	@Test
	void authDisabled() {
		FireboltDiscoveryDocument document = parse("{\"$schema\":\"" + SCHEMA + "\",\"instance\":{\"id\":\"01HZ\",\"auth\":null}}");
		assertTrue(document.isRecognized());
		assertFalse(document.isAuthEnabled());
	}

	@Test
	void authFieldMissingMeansDisabled() {
		FireboltDiscoveryDocument document = parse("{\"$schema\":\"" + SCHEMA + "\",\"instance\":{\"id\":\"01HZ\"}}");
		assertTrue(document.isRecognized());
		assertFalse(document.isAuthEnabled());
	}

	@Test
	void localAuthorizationServer() {
		FireboltDiscoveryDocument document = parse(authEnabledDocument("[{\"name\":\"corporate_okta\"},{\"name\":\"_local\"}]", RESOURCE));
		assertTrue(document.isAuthEnabled());
		assertTrue(document.isLocalAuthorizationServerAdvertised());
		assertEquals(RESOURCE, document.getResource());
	}

	@Test
	void onlyExternalAuthorizationServers() {
		FireboltDiscoveryDocument document = parse(authEnabledDocument("[{\"name\":\"corporate_okta\"}]", RESOURCE));
		assertTrue(document.isAuthEnabled());
		assertFalse(document.isLocalAuthorizationServerAdvertised());
	}

	@Test
	void authEnabledWithoutOauthDetails() {
		FireboltDiscoveryDocument document = parse("{\"$schema\":\"" + SCHEMA + "\",\"instance\":{\"id\":\"01HZ\",\"auth\":{}}}");
		assertTrue(document.isAuthEnabled());
		assertFalse(document.isLocalAuthorizationServerAdvertised());
		assertNull(document.getResource());
	}

	@Test
	void unknownSchemaIsNotRecognized() {
		assertFalse(parse("{\"$schema\":\"https://schemas.firebolt.io/discovery/v2/firebolt.json\",\"instance\":{\"auth\":{}}}").isRecognized());
		assertFalse(parse("{\"instance\":{\"auth\":null}}").isRecognized());
		assertFalse(parse("{\"$schema\":\"" + SCHEMA + "\"}").isRecognized());
		assertFalse(parse("{\"status\":\"ok\"}").isAuthEnabled());
	}

	static String authEnabledDocument(String authorizationServers, String resource) {
		return "{\"$schema\":\"" + SCHEMA + "\",\"instance\":{\"id\":\"01HZ\",\"auth\":{\"oauth\":{"
				+ "\"protectedResource\":{\"resource\":\"" + resource + "\"},"
				+ "\"authorizationServers\":" + authorizationServers + "}}}}";
	}

	private static FireboltDiscoveryDocument parse(String json) {
		return new FireboltDiscoveryDocument(new JSONObject(json));
	}
}
