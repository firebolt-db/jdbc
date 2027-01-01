package com.firebolt.jdbc.client.query;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import okhttp3.MediaType;
import okhttp3.RequestBody;
import okio.BufferedSink;

/**
 * The body of a statement that must not be sent again once the engine may have run it. As soon as the driver starts to
 * send it, it becomes a one-shot body, and neither OkHttp nor the driver sends those again.
 */
@RequiredArgsConstructor
class SendOnceRequestBody extends RequestBody {

	@Getter(AccessLevel.PACKAGE) // visible for testing
	private final RequestBody body;
	private final AtomicBoolean mayHaveRun;

	@Override
	public MediaType contentType() {
		return body.contentType();
	}

	@Override
	public long contentLength() throws IOException {
		return body.contentLength();
	}

	@Override
	public boolean isOneShot() {
		return mayHaveRun.get();
	}

	@Override
	public void writeTo(BufferedSink sink) throws IOException {
		mayHaveRun.set(true);
		body.writeTo(sink);
	}
}
