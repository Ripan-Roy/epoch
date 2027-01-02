package io.epoch.sdk;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigInteger;
import java.util.function.Consumer;

record StreamFollow(
    RegionalClientCore.Route route,
    int shard,
    BigInteger offset,
    int frames,
    Consumer<JsonNode> receive) {
  private static final ObjectReader READER =
      RegionalClientCore.MAPPER
          .reader()
          .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
          .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

  void read(InputStream input) throws IOException {
    BigInteger cursor = offset;
    for (int i = 0; i < frames; i++) {
      ByteArrayOutputStream line = new ByteArrayOutputStream();
      for (int next = input.read(); next != '\n'; next = input.read()) {
        if (next < 0 || line.size() >= (16 << 20) - 1) {
          throw new IOException("incomplete or oversized follow frame");
        }
        line.write(next);
      }
      JsonNode frame = READER.readTree(line.toByteArray());
      cursor = validate(frame, cursor);
      receive.accept(frame);
    }
    if (input.read() != -1) {
      throw new IOException("unexpected data after follow frames");
    }
  }

  private BigInteger validate(JsonNode frame, BigInteger cursor) throws IOException {
    if (!frame.path("shard_index").isInt()
        || frame.path("shard_index").intValue() != shard
        || !route.resourceGeneration().equals(frame.path("resource_generation").textValue())
        || !route.tabletEpoch().equals(frame.path("tablet_epoch").textValue())
        || !"local".equals(frame.path("observation_scope").textValue())
        || !"linearizable".equals(frame.path("read_consistency").textValue())
        || !frame.path("linearizable_read_barrier").booleanValue()
        || decimal(frame, "read_barrier_term").signum() == 0
        || decimal(frame, "read_barrier_applied_index")
                .compareTo(decimal(frame, "read_barrier_index"))
            < 0) {
      throw new IOException("invalid follow metadata");
    }
    BigInteger next = decimal(frame, "next_offset");
    JsonNode record = frame.path("record");
    if (record.isNull() && next.equals(cursor)) {
      return cursor;
    }
    BigInteger position = decimal(record, "offset");
    decimal(record, "appended_at_ms");
    if (!record.path("partition").isInt()
        || record.path("partition").intValue() != shard
        || !record.path("envelope").isObject()
        || position.compareTo(cursor) < 0
        || !position.add(BigInteger.ONE).equals(next)) {
      throw new IOException("invalid follow record or cursor");
    }
    return next;
  }

  private static BigInteger decimal(JsonNode node, String name) throws IOException {
    String value = node.path(name).textValue();
    if (value == null
        || !value.matches("0|[1-9][0-9]{0,19}")
        || new BigInteger(value).compareTo(RegionalClientCore.MAX_U64) > 0) {
      throw new IOException("invalid follow field " + name);
    }
    return new BigInteger(value);
  }
}
