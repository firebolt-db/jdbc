package com.firebolt.jdbc.exception;

import java.sql.SQLException;
import java.util.OptionalInt;
import lombok.Getter;

import static com.firebolt.jdbc.exception.ExceptionType.CONFLICT;
import static com.firebolt.jdbc.exception.ExceptionType.ERROR;
import static com.firebolt.jdbc.exception.ExceptionType.INVALID_REQUEST;
import static com.firebolt.jdbc.exception.ExceptionType.REQUEST_BODY_TOO_LARGE;
import static com.firebolt.jdbc.exception.ExceptionType.RESOURCE_NOT_FOUND;
import static com.firebolt.jdbc.exception.ExceptionType.TOO_MANY_REQUESTS;
import static com.firebolt.jdbc.exception.ExceptionType.UNAUTHORIZED;
import static java.net.HttpURLConnection.HTTP_BAD_REQUEST;
import static java.net.HttpURLConnection.HTTP_CONFLICT;
import static java.net.HttpURLConnection.HTTP_ENTITY_TOO_LARGE;
import static java.net.HttpURLConnection.HTTP_NOT_FOUND;
import static java.net.HttpURLConnection.HTTP_UNAUTHORIZED;

public class FireboltException extends SQLException {

	private static final int HTTP_TOO_MANY_REQUESTS = 429;

	@Getter
	private final ExceptionType type;
	@Getter
	private final String errorMessageFromServer;
	// null if there is none. Not an OptionalInt, because that is not serializable
	private final Integer httpStatusCode;

	public FireboltException(ExceptionType type) {
		super();
		this.type = type;
		errorMessageFromServer = null;
		httpStatusCode = null;
	}

	public FireboltException(String message) {
		super(message);
		type = ExceptionType.ERROR;
		errorMessageFromServer = null;
		httpStatusCode = null;
	}

	public FireboltException(String message, Integer httpStatusCode) {
		super(message);
		type = getExceptionType(httpStatusCode);
		errorMessageFromServer = null;
		this.httpStatusCode = httpStatusCode;
	}

	public FireboltException(String message, Integer httpStatusCode, String errorMessageFromServer) {
		super(message);
		type = getExceptionType(httpStatusCode);
		this.errorMessageFromServer = errorMessageFromServer;
		this.httpStatusCode = httpStatusCode;
	}

	public FireboltException(String message, Integer httpStatusCode, String errorMessageFromServer, SQLState state) {
		super(message, state.getCode());
		type = getExceptionType(httpStatusCode);
		this.errorMessageFromServer = errorMessageFromServer;
		this.httpStatusCode = httpStatusCode;
	}

	/**
	 * For a response whose status does not tell the type of the error
	 */
	public FireboltException(String message, Integer httpStatusCode, String errorMessageFromServer, ExceptionType type) {
		super(message);
		this.type = type;
		this.errorMessageFromServer = errorMessageFromServer;
		this.httpStatusCode = httpStatusCode;
	}

	public FireboltException(String message, Throwable cause) {
		this(message, cause, ExceptionType.ERROR);
	}

	public FireboltException(String message, Throwable cause, SQLState state) {
		this(message, cause, ExceptionType.ERROR, state);
	}

	public FireboltException(String message, ExceptionType type) {
		super(message);
		this.type = type;
		errorMessageFromServer = null;
		httpStatusCode = null;
	}

	public FireboltException(String message, Integer httpStatusCode, Throwable cause) {
		super(message, cause);
		type = getExceptionType(httpStatusCode);
		errorMessageFromServer = null;
		this.httpStatusCode = httpStatusCode;
	}

	public FireboltException(String message, Throwable cause, ExceptionType type) {
		super(message, cause);
		this.type = type;
		errorMessageFromServer = null;
		httpStatusCode = null;
	}

	public FireboltException(String message, Throwable cause, ExceptionType type, SQLState state) {
		super(message, state.getCode(), cause);
		this.type = type;
		errorMessageFromServer = null;
		httpStatusCode = null;
	}

	public FireboltException(String message, int httpStatusCode, SQLState state) {
		super(message, state.getCode());
		type = getExceptionType(httpStatusCode);
		errorMessageFromServer = null;
		this.httpStatusCode = httpStatusCode;
	}

	/**
	 * Returns the HTTP status code of the response that caused this error. If this exception has none of its own, it is
	 * the one of the nearest {@link FireboltException} in the cause chain that has one.
	 *
	 * @return the HTTP status code, or empty if no response caused the error: the connection was refused, dropped or
	 *         timed out before the server answered, or the driver itself raised the error
	 */
	public OptionalInt getHttpStatusCode() {
		for (Throwable e = this; e != null; e = e.getCause()) {
			if (e instanceof FireboltException && ((FireboltException) e).httpStatusCode != null) {
				return OptionalInt.of(((FireboltException) e).httpStatusCode);
			}
		}
		return OptionalInt.empty();
	}

	private static ExceptionType getExceptionType(Integer httpStatusCode) {
		if (httpStatusCode == null) {
			return ERROR;
		}

		// have them ordered based on the status code
		switch (httpStatusCode) {
			case HTTP_BAD_REQUEST:              // 400
				return INVALID_REQUEST;
			case HTTP_UNAUTHORIZED:             // 401
				return UNAUTHORIZED;
			case HTTP_NOT_FOUND:                // 404
				return RESOURCE_NOT_FOUND;
			case HTTP_CONFLICT:                 // 409
				return CONFLICT;
			case HTTP_ENTITY_TOO_LARGE:         // 413
				return REQUEST_BODY_TOO_LARGE;
			case HTTP_TOO_MANY_REQUESTS:        // 429
				return TOO_MANY_REQUESTS;
			default:
				return ERROR;
		}
	}
}
