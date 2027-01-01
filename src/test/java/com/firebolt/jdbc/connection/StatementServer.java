package com.firebolt.jdbc.connection;

import java.io.IOException;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;
import okhttp3.HttpUrl;
import okhttp3.mockwebserver.Dispatcher;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;
import okio.Buffer;
import okio.GzipSource;

/**
 * A mock engine. It records every request and answers 200, unless a test has set another answer for the statement.
 */
class StatementServer implements AutoCloseable {

    static final String HOST = "127.0.0.1";

    private final MockWebServer server = new MockWebServer();
    private final List<ReceivedRequest> requests = new CopyOnWriteArrayList<>();
    private final Map<String, Deque<MockResponse>> nextAnswers = new ConcurrentHashMap<>();
    private final Map<String, MockResponse> fixedAnswers = new ConcurrentHashMap<>();
    private volatile StatementServer redirectTarget;
    private volatile int redirectStatus;

    StatementServer() throws IOException {
        server.setDispatcher(new Dispatcher() {
            @Override
            public MockResponse dispatch(RecordedRequest recordedRequest) {
                ReceivedRequest request = new ReceivedRequest(recordedRequest);
                requests.add(request);
                return answer(request);
            }
        });
        server.start(InetAddress.getByName(HOST), 0);
    }

    /**
     * Sets the answers to the next requests that contain the text. After those, the server answers 200 again.
     */
    void answerNext(String text, MockResponse... answers) {
        nextAnswers.put(text, new ArrayDeque<>(Arrays.asList(answers)));
    }

    /**
     * Sets the answer to all requests that contain the text.
     */
    void answerAlways(String text, MockResponse answer) {
        fixedAnswers.put(text, answer);
    }

    /**
     * Redirects all requests from now on to the same path and parameters on another server.
     */
    void redirectTo(StatementServer target, int status) {
        redirectStatus = status;
        redirectTarget = target;
    }

    List<ReceivedRequest> requestsWith(String text) {
        return requests.stream().filter(request -> request.contains(text)).collect(Collectors.toList());
    }

    int getPort() {
        return server.getPort();
    }

    String getUrl() {
        return "http://" + HOST + ":" + getPort();
    }

    @Override
    public void close() throws IOException {
        server.close();
    }

    private synchronized MockResponse answer(ReceivedRequest request) {
        if (redirectTarget != null) {
            HttpUrl location = request.url.newBuilder().port(redirectTarget.getPort()).build();
            return new MockResponse().setResponseCode(redirectStatus).setHeader("Location", location);
        }
        for (Map.Entry<String, Deque<MockResponse>> entry : nextAnswers.entrySet()) {
            if (request.contains(entry.getKey()) && !entry.getValue().isEmpty()) {
                return entry.getValue().poll();
            }
        }
        return fixedAnswers.entrySet().stream()
                .filter(entry -> request.contains(entry.getKey()))
                .map(entry -> entry.getValue().clone())
                .findFirst()
                .orElseGet(() -> success(request));
    }

    private MockResponse success(ReceivedRequest request) {
        String path = request.url.encodedPath();
        if (path.equals("/auth/v1/login")) {
            return new MockResponse().setBody("{\"access_token\":\"my_token\",\"expires_in\":3600}");
        }
        if (path.endsWith("engines:getURLByDatabaseName")) {
            return new MockResponse().setBody("{\"engine_url\":\"" + HOST + "\"}");
        }
        if ("true".equals(request.url.queryParameter("async"))) {
            return new MockResponse().setBody("{\"token\":\"my_async_token\"}");
        }
        // The driver asks for an output format if it expects a result.
        boolean hasResult = request.url.queryParameter("output_format") != null;
        return hasResult ? new MockResponse().setBody("x\nint\n1\n") : new MockResponse();
    }

    static class ReceivedRequest {
        private final HttpUrl url;
        private final byte[] body;
        private final String bodyText;
        private final String contentType;
        private final String contentEncoding;
        private final int sequenceNumber;

        private ReceivedRequest(RecordedRequest request) {
            url = request.getRequestUrl();
            contentType = request.getHeader("Content-Type");
            contentEncoding = request.getHeader("Content-Encoding");
            sequenceNumber = request.getSequenceNumber();
            body = "gzip".equals(contentEncoding) ? unzip(request.getBody()) : request.getBody().clone().readByteArray();
            bodyText = new String(body, StandardCharsets.UTF_8);
        }

        private static byte[] unzip(Buffer zipped) {
            Buffer plain = new Buffer();
            try (GzipSource source = new GzipSource(zipped.clone())) {
                plain.writeAll(source);
            } catch (IOException e) {
                throw new IllegalStateException("The request body is not valid gzip", e);
            }
            return plain.readByteArray();
        }

        /**
         * Looks in the body and in the URL parameters, because the driver sends the settings of SET as URL parameters.
         */
        private boolean contains(String text) {
            return bodyText.contains(text) || (url.query() != null && url.query().contains(text));
        }

        byte[] getBody() {
            return body;
        }

        String getContentType() {
            return contentType;
        }

        boolean isZipped() {
            return "gzip".equals(contentEncoding);
        }

        String getParameter(String name) {
            return url.queryParameter(name);
        }

        /**
         * Whether the HTTP connection had already carried another request.
         */
        boolean cameOnUsedConnection() {
            return sequenceNumber > 0;
        }
    }
}
