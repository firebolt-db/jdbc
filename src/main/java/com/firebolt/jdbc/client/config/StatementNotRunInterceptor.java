package com.firebolt.jdbc.client.config;

import java.io.IOException;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.NonNull;
import okhttp3.Interceptor;
import okhttp3.Response;

import static java.net.HttpURLConnection.HTTP_UNAUTHORIZED;

/**
 * Some answers say that the engine has not run the statement: it has to be sent to another place or with another token.
 * This interceptor then resets the flag that StatementClientImpl has attached to the request, so that the statement can
 * be sent again. It has to be a network interceptor, because OkHttp follows redirects before the others see the answer.
 */
class StatementNotRunInterceptor implements Interceptor {

	private static final int HTTP_TEMPORARY_REDIRECT = 307;
	private static final int HTTP_PERMANENT_REDIRECT = 308;
	private static final int HTTP_MISDIRECTED_REQUEST = 421;
	private static final Set<Integer> NOT_RUN = Set.of(HTTP_TEMPORARY_REDIRECT, HTTP_PERMANENT_REDIRECT,
			HTTP_UNAUTHORIZED, HTTP_MISDIRECTED_REQUEST);

	@NonNull
	@Override
	public Response intercept(@NonNull Chain chain) throws IOException {
		Response response = chain.proceed(chain.request());
		AtomicBoolean mayHaveRun = chain.request().tag(AtomicBoolean.class);
		if (mayHaveRun != null && NOT_RUN.contains(response.code())) {
			mayHaveRun.set(false);
		}
		return response;
	}
}
