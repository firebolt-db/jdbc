[![.github/workflows/build.yml](https://github.com/firebolt-db/jdbc/actions/workflows/build.yml/badge.svg)](https://github.com/firebolt-db/jdbc/actions/workflows/build.yml)
[![Quality Gate Status](https://sonarcloud.io/api/project_badges/measure?project=firebolt-db_jdbc&metric=alert_status)](https://sonarcloud.io/summary/new_code?id=firebolt-db_jdbc)
[![Coverage](https://sonarcloud.io/api/project_badges/measure?project=firebolt-db_jdbc&metric=coverage)](https://sonarcloud.io/summary/new_code?id=firebolt-db_jdbc)
<br/><br/>
[![Firebolt logo](https://assets.website-files.com/5e8a264ceaf4870394477fc7/5e8a264ceaf4879f75477fdd_logo_website.svg)](https://firebolt.io)<br/>

The official JDBC driver for Firebolt.

## Documentation
To download the JDBC driver and learn how to use it, please see the official [Firebolt documentation](https://docs.firebolt.io/Guides/developing-with-firebolt/connecting-with-jdbc.html).

## Firebolt Core and self-managed engines
Connect to an engine you run yourself (Firebolt Core, or a self-managed deployment) by passing its address in the `url` property. The address must include the protocol, host and port. The database is optional.

```
jdbc:firebolt:my_database?url=https://firebolt.example.com:3473
```

### Authentication with local users
If the engine has authentication enabled, pass the username and password of a local Firebolt user as `user` and `password`. Local users are the admin from the engine's configuration and users created with `CREATE USER ... WITH PASSWORD`.

```java
Properties properties = new Properties();
properties.setProperty("user", "alice");
properties.setProperty("password", System.getenv("FIREBOLT_PASSWORD"));
try (Connection connection = DriverManager.getConnection("jdbc:firebolt:my_database?url=https://firebolt.example.com:3473", properties)) {
    // run queries
}
```

The driver reads `/.well-known/firebolt` from the engine to see whether it requires authentication. If it does, the driver gets an access token from `<url>/oauth/token` while connecting, so a wrong password fails the connection. The token is renewed automatically when it expires or the engine rejects it.

The username and password are sent only after the engine reports that authentication is enabled. Engines with authentication disabled, and engines released before local authentication, receive no credentials, so existing connection strings keep working unchanged.

Notes:
- **Use https.** When authentication is enabled and `url` starts with `http://`, the connection fails, because the password and tokens would be sent unencrypted. On a trusted network you can allow it with `allow_insecure_auth=true`. The driver then logs a warning.
- **Self-signed certificates:** point `ssl_certificate_path` at the CA or server certificate. `ssl_mode=none` turns off certificate verification and is meant for local testing only.
- **Local users only.** Engines that only offer login through an external identity provider (OIDC/SSO) are not supported. The connection fails with an error saying so.
- **Connect to the engine directly.** The driver does not send an engine selector (the `X-Firebolt-Engine` header or `engine` parameter of the self-managed Instance Gateway), so set `url` to the engine's own address.

## Development
The code of this repository is formatted using the Eclipse formatter, which was chosen because it is supported by multiple modern IDEs (such as Intellij).

### Formatter configuration for Intellij
1. Download and install [Adapter for Eclipse Code Formatter](https://github.com/google/google-java-format)
   1. Refer to the [instructions](https://github.com/krasa/EclipseCodeFormatter#instructions) if needed
2. Configure as illustrated [here](images/formatter-config.png)
