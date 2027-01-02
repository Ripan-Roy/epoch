package epoch

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"unicode/utf8"
)

// StreamCursor binds a shard offset to its resource incarnation. Leave
// ResourceGeneration empty only when starting a new follow session.
type StreamCursor struct {
	ResourceGeneration string
	Offset             uint64
}

// Follow delivers exactly frames committed records or idle heartbeats on one
// connection. Numeric JSON values use json.Number to preserve precision.
// Returning an error stops delivery. No callback is retried.
func (client *RegionalStreamClient) Follow(ctx context.Context, stream string, shard uint32, cursor StreamCursor, frames uint32, receive func(Document) error) error {
	regional := client.regionalClient()
	if regional == nil || frames < 1 || frames > 64 || receive == nil {
		return fmt.Errorf("epoch: follow requires a configured client, 1..64 frames and a receiver")
	}
	path, err := regional.resourceShardPath("streams", "stream", stream, shard)
	if err != nil {
		return err
	}
	transport, route, err := regional.discoverLeader(ctx, path)
	if err != nil {
		return err
	}
	if cursor.ResourceGeneration != "" && cursor.ResourceGeneration != route.ResourceGeneration {
		return fmt.Errorf("epoch: Stream generation changed before follow")
	}
	endpoint, ok := transport.(*HTTPTransport)
	if !ok {
		return fmt.Errorf("epoch: follow requires HTTPTransport")
	}
	response, err := endpoint.send(ctx, Request{Method: "GET", Path: path + "/follow",
		Query:   url.Values{"offset": {strconv.FormatUint(cursor.Offset, 10)}, "frames": {strconv.Itoa(int(frames))}},
		Headers: mergedRegionalHeaders(map[string]string{"accept": "application/x-ndjson", regionalReadHeader: "linearizable"}, regional.token, route)})
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		body, err := readBounded(response.Body)
		if err != nil {
			return err
		}
		return decodeAPIError(response.StatusCode, body)
	}
	if media, _, _ := strings.Cut(response.Header.Get("Content-Type"), ";"); media != "application/x-ndjson" {
		return fmt.Errorf("epoch: expected NDJSON follow response")
	}
	reader := bufio.NewReader(response.Body)
	for range frames {
		if err := ctx.Err(); err != nil {
			return err
		}
		line, err := readFollowLine(reader)
		if err != nil {
			return err
		}
		var frame Document
		decoder := json.NewDecoder(bytes.NewReader(line))
		decoder.UseNumber()
		if !utf8.Valid(line) || !json.Valid(line) || decoder.Decode(&frame) != nil {
			return fmt.Errorf("epoch: invalid follow JSON")
		}
		cursor.Offset, err = validateFollowFrame(frame, route, shard, cursor.Offset)
		if err != nil {
			return err
		}
		if err = receive(frame); err != nil {
			return err
		}
	}
	if _, err := reader.ReadByte(); err != io.EOF {
		if err != nil {
			return err
		}
		return fmt.Errorf("epoch: unexpected data after follow frames")
	}
	return nil
}

func readFollowLine(reader *bufio.Reader) ([]byte, error) {
	var line []byte
	for {
		part, err := reader.ReadSlice('\n')
		if len(line)+len(part) > maxResponseBytes {
			return nil, fmt.Errorf("epoch: follow frame too large")
		}
		line = append(line, part...)
		if err == nil {
			return line, nil
		}
		if err != bufio.ErrBufferFull {
			return nil, fmt.Errorf("epoch: incomplete follow frame: %w", err)
		}
	}
}

func followDecimal(value any) (uint64, bool) {
	s, ok := value.(string)
	n, err := strconv.ParseUint(s, 10, 64)
	return n, ok && err == nil && strconv.FormatUint(n, 10) == s
}

func validateFollowFrame(frame Document, route regionalRoute, shard uint32, offset uint64) (uint64, error) {
	next, valid := followDecimal(frame["next_offset"])
	term, validTerm := followDecimal(frame["read_barrier_term"])
	index, validIndex := followDecimal(frame["read_barrier_index"])
	applied, validApplied := followDecimal(frame["read_barrier_applied_index"])
	shardNumber := json.Number(strconv.FormatUint(uint64(shard), 10))
	raw, present := frame["record"]
	if !valid || !present || !validTerm || term == 0 || !validIndex || !validApplied || applied < index ||
		frame["shard_index"] != shardNumber || frame["resource_generation"] != route.ResourceGeneration ||
		frame["tablet_epoch"] != route.TabletEpoch || frame["read_consistency"] != "linearizable" ||
		frame["linearizable_read_barrier"] != true || frame["observation_scope"] != "local" {
		return 0, fmt.Errorf("epoch: invalid follow metadata")
	}
	if raw == nil && next == offset {
		return next, nil
	}
	record, ok := raw.(map[string]any)
	pos, validPosition := followDecimal(record["offset"])
	_, timestamp := followDecimal(record["appended_at_ms"])
	_, event := record["envelope"].(map[string]any)
	if !ok || !event || !timestamp || record["partition"] != shardNumber || !validPosition || pos < offset || next == 0 || next != pos+1 {
		return 0, fmt.Errorf("epoch: invalid follow record or cursor")
	}
	return next, nil
}
