package io.epoch.sdk;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpServer;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

final class StreamFollowTest {
  private static final Path WIRE = Path.of("../../tests/fixtures/stream-follow.ndjson");
  private static final String ROUTE =
      """
 {"resource_generation":"5","tablet_epoch":"3","term":"2","accepts_writes":true}
 """;

  @Test
  void deliversBeforeEofAndPinsGeneration() throws Exception {
    String wire = Files.readString(WIRE);
    HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    CountDownLatch first = new CountDownLatch(1);
    AtomicInteger follows = new AtomicInteger();
    server.createContext(
        "/",
        exchange -> {
          try (exchange) {
            var headers = exchange.getRequestHeaders();
            assertEquals("Bearer token", headers.getFirst("Authorization"));
            if (!exchange.getRequestURI().getPath().endsWith("/follow")) {
              exchange.sendResponseHeaders(200, 0);
              exchange.getResponseBody().write(ROUTE.getBytes(StandardCharsets.UTF_8));
              return;
            }
            follows.incrementAndGet();
            assertEquals(
                "/v1/organizations/acme/projects/shop/environments/dev"
                    + "/namespaces/core/streams/orders/shards/1/follow",
                exchange.getRequestURI().getPath());
            assertTrue(exchange.getRequestURI().getQuery().contains("offset=7"));
            assertTrue(exchange.getRequestURI().getQuery().contains("frames=2"));
            assertEquals("application/x-ndjson", headers.getFirst("Accept"));
            assertEquals("5", headers.getFirst("x-epoch-resource-generation"));
            assertEquals("3", headers.getFirst("x-epoch-tablet-epoch"));
            assertEquals("linearizable", headers.getFirst("x-epoch-read-consistency"));
            exchange.getResponseHeaders().set("Content-Type", "application/x-ndjson");
            exchange.sendResponseHeaders(200, 0);
            int split = wire.indexOf('\n') + 1;
            var output = exchange.getResponseBody();
            output.write(wire.substring(0, split).getBytes(StandardCharsets.UTF_8));
            output.flush();
            try {
              if (first.await(3, TimeUnit.SECONDS)) {
                output.write(wire.substring(split).getBytes(StandardCharsets.UTF_8));
              }
            } catch (InterruptedException interrupted) {
              Thread.currentThread().interrupt();
            }
          }
        });
    server.start();
    try {
      var client =
          new RegionalStreamClient(
              List.of(URI.create("http://127.0.0.1:" + server.getAddress().getPort())),
              "token",
              new RegionalScope("acme", "shop", "dev", "core"),
              Duration.ofSeconds(5));
      List<String> received = new ArrayList<>();
      client.follow(
          "orders",
          1,
          BigInteger.valueOf(7),
          2,
          "5",
          frame -> {
            received.add(frame.path("next_offset").textValue());
            first.countDown();
          });
      assertEquals(List.of("7", "10"), received);
      assertThrows(
          IOException.class, () -> client.follow("orders", 1, BigInteger.TEN, 1, "4", frame -> {}));
      assertEquals(1, follows.get());
    } finally {
      server.stop(0);
    }
  }

  @Test
  void rejectsMalformedOrInterruptedSessions() throws IOException {
    String wire = Files.readString(WIRE);
    for (String body :
        List.of(
            wire.stripTrailing(),
            wire + "extra",
            wire.replace("\"tablet_epoch\":\"3\"", "\"tablet_epoch\":\"4\""),
            wire.replace("\"next_offset\":\"7\"", "\"next_offset\":\"8\""),
            wire.replace("\"partition\":1", "\"partition\":0"))) {
      List<JsonNode> received = new ArrayList<>();
      StreamFollow session =
          new StreamFollow(
              new RegionalClientCore.Route("5", "3", "2", null),
              1,
              BigInteger.valueOf(7),
              2,
              received::add);
      assertThrows(
          IOException.class,
          () -> session.read(new ByteArrayInputStream(body.getBytes(StandardCharsets.UTF_8))));
      assertEquals(
          body.endsWith("extra")
              ? 2
              : body.contains("\"tablet_epoch\":\"4\"") || body.contains("\"next_offset\":\"8\"")
                  ? 0
                  : 1,
          received.size());
    }
  }
}
