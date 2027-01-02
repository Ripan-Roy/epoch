package io.epoch.sdk;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.NullNode;
import com.fasterxml.jackson.databind.node.TextNode;
import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.StringJoiner;

/** JDK HTTP client transport with no networking dependency beyond Java itself. */
public final class HttpTransport implements Transport {
  static final String USER_AGENT = "epoch-java/0.2.0-beta.12";

  private final String baseUrl;
  private final Duration timeout;
  private final HttpClient client;
  private final ObjectMapper mapper;

  public HttpTransport(URI baseUri, Duration timeout) {
    this(baseUri, timeout, null);
  }

  public HttpTransport(URI baseUri, Duration timeout, TlsConfig tls) {
    Objects.requireNonNull(baseUri, "baseUri");
    if (!("http".equals(baseUri.getScheme()) || "https".equals(baseUri.getScheme()))
        || baseUri.getHost() == null
        || baseUri.getQuery() != null
        || baseUri.getFragment() != null) {
      throw new IllegalArgumentException(
          "baseUri must be an absolute HTTP(S) URI without query or fragment");
    }
    if (Objects.requireNonNull(timeout, "timeout").isZero() || timeout.isNegative()) {
      throw new IllegalArgumentException("timeout must be greater than zero");
    }
    if (tls != null && !"https".equals(baseUri.getScheme())) {
      throw new IllegalArgumentException("a TLS-configured transport requires an https baseUri");
    }
    baseUrl = stripTrailingSlash(baseUri.toString());
    this.timeout = timeout;
    HttpClient.Builder clientBuilder =
        HttpClient.newBuilder().connectTimeout(timeout).followRedirects(HttpClient.Redirect.NEVER);
    if (tls != null) {
      try {
        clientBuilder.sslContext(tls.sslContext());
      } catch (IOException error) {
        throw new IllegalArgumentException("invalid Epoch TLS configuration", error);
      }
    }
    client = clientBuilder.build();
    mapper = new ObjectMapper();
  }

  @Override
  public JsonNode request(String method, String path, JsonNode body, Map<String, ?> query)
      throws IOException, InterruptedException {
    return request(method, path, body, query, Map.of());
  }

  @Override
  public JsonNode request(
      String method, String path, JsonNode body, Map<String, ?> query, Map<String, String> headers)
      throws IOException, InterruptedException {
    URI uri = URI.create(baseUrl + normalizePath(path) + encodeQuery(query));
    HttpRequest.Builder builder =
        HttpRequest.newBuilder(uri)
            .timeout(timeout)
            .header("accept", "application/json")
            .header("user-agent", USER_AGENT);
    if (body == null) {
      builder.method(method.toUpperCase(Locale.ROOT), HttpRequest.BodyPublishers.noBody());
    } else {
      builder.header("content-type", "application/json");
      builder.method(
          method.toUpperCase(Locale.ROOT),
          HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(body)));
    }
    if (headers != null) {
      headers.forEach(
          (name, value) -> {
            if ("host".equalsIgnoreCase(name) || "content-length".equalsIgnoreCase(name)) {
              throw new IllegalArgumentException(
                  "request header " + name + " is managed by the HTTP transport");
            }
            builder.header(name, value);
          });
    }

    HttpResponse<String> response;
    try {
      response = client.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    } catch (IOException error) {
      throw new EpochApiException(
          0, "transport_error", error.getMessage(), NullNode.instance, error);
    }
    if (response.statusCode() >= 200 && response.statusCode() < 300) {
      return decodeSuccess(response.body());
    }
    throw failure(response.statusCode(), response.body());
  }

  private EpochApiException failure(int status, String body) {
    JsonNode responseBody = decodeError(body);
    JsonNode error = responseBody.path("error");
    String code = error.path("code").asText(responseBody.path("code").asText("http_error"));
    String detail =
        error.path("detail").asText(responseBody.path("message").asText("HTTP " + status));
    return new EpochApiException(status, code, detail, responseBody);
  }

  void follow(String path, Map<String, String> headers, StreamFollow session)
      throws IOException, InterruptedException {
    URI uri =
        URI.create(
            baseUrl
                + normalizePath(path)
                + encodeQuery(Map.of("offset", session.offset(), "frames", session.frames())));
    HttpRequest.Builder builder =
        HttpRequest.newBuilder(uri)
            .timeout(timeout)
            .header("accept", "application/x-ndjson")
            .header("user-agent", USER_AGENT);
    headers.forEach(builder::header);
    HttpResponse<InputStream> response =
        client.send(builder.GET().build(), HttpResponse.BodyHandlers.ofInputStream());
    try (InputStream input = response.body()) {
      // ofInputStream can return as soon as headers arrive. Bound stalled body reads too.
      Thread timer = Thread.startVirtualThread(() -> closeAfterTimeout(input));
      try {
        if (response.statusCode() != 200) {
          throw failure(
              response.statusCode(),
              new String(input.readNBytes(16 << 20), StandardCharsets.UTF_8));
        }
        String media = response.headers().firstValue("Content-Type").orElse("").split(";", 2)[0];
        if (!media.equalsIgnoreCase("application/x-ndjson")) {
          throw new IOException("expected NDJSON follow response");
        }
        session.read(new BufferedInputStream(input));
      } finally {
        timer.interrupt();
      }
    }
  }

  private void closeAfterTimeout(InputStream input) {
    try {
      Thread.sleep(timeout);
      input.close();
    } catch (InterruptedException done) {
      Thread.currentThread().interrupt();
    } catch (IOException ignored) {
      // The consuming thread handles transport errors.
    }
  }

  private JsonNode decodeSuccess(String body) throws IOException {
    if (body == null || body.isBlank()) {
      return NullNode.instance;
    }
    try {
      return mapper.readTree(body);
    } catch (JsonProcessingException error) {
      throw new IOException("Epoch returned invalid JSON", error);
    }
  }

  private JsonNode decodeError(String body) {
    if (body == null || body.isBlank()) {
      return NullNode.instance;
    }
    try {
      return mapper.readTree(body);
    } catch (JsonProcessingException error) {
      return TextNode.valueOf(body);
    }
  }

  private static String normalizePath(String path) {
    if (path == null || path.isBlank()) {
      throw new IllegalArgumentException("path is required");
    }
    return path.startsWith("/") ? path : "/" + path;
  }

  private static String encodeQuery(Map<String, ?> query) {
    if (query == null || query.isEmpty()) {
      return "";
    }
    StringJoiner encoded = new StringJoiner("&", "?", "");
    query.forEach(
        (key, value) -> {
          if (value != null) {
            encoded.add(urlEncode(key) + "=" + urlEncode(value.toString()));
          }
        });
    return encoded.length() == 1 ? "" : encoded.toString();
  }

  private static String urlEncode(String value) {
    return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
  }

  private static String stripTrailingSlash(String value) {
    int end = value.length();
    while (end > 0 && value.charAt(end - 1) == '/') {
      end--;
    }
    return value.substring(0, end);
  }
}
