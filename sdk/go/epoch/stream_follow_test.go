package epoch

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestFollowWire(t *testing.T) {
	data, err := os.ReadFile("../../../tests/fixtures/stream-follow.ndjson")
	if err != nil {
		t.Fatal(err)
	}
	first, last, _ := bytes.Cut(data, []byte("\n"))
	for _, tc := range []struct {
		name    string
		body    []byte
		count   int
		success bool
	}{
		{"sparse", data, 2, true},
		{"truncated", data[:len(data)-1], 1, false},
		{"short", append(bytes.Clone(first), '\n'), 1, false},
		{"epoch", bytes.ReplaceAll(data, []byte(`"tablet_epoch":"3"`), []byte(`"tablet_epoch":"4"`)), 0, false},
		{"advance", bytes.ReplaceAll(data, []byte(`"next_offset":"7"`), []byte(`"next_offset":"8"`)), 0, false},
		{"duplicate", append(bytes.Clone(last), last...), 1, false},
		{"extra", append(bytes.Clone(data), last...), 2, false},
		{"cancel", data, 1, false},
		{"generation", data, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			delivered := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "GET" || r.Header.Get("Authorization") != "Bearer token" {
					t.Error("missing auth or wrong method")
				}
				if !strings.HasSuffix(r.URL.Path, "/follow") {
					io.WriteString(w, `{"resource_generation":"5","tablet_epoch":"3","term":"2","accepts_writes":true}`)
					return
				}
				calls.Add(1)
				if r.URL.Path != "/v1/organizations/acme/projects/shop/environments/dev/namespaces/core/streams/orders/shards/1/follow" || r.URL.Query().Get("offset") != "7" || r.URL.Query().Get("frames") != "2" || r.Header.Get(regionalGenerationHeader) != "5" || r.Header.Get(regionalTabletEpochHeader) != "3" || r.Header.Get(regionalReadHeader) != "linearizable" || r.Header.Get("Accept") != "application/x-ndjson" {
					t.Error("invalid follow request")
				}
				w.Header().Set("Content-Type", "application/x-ndjson")
				if tc.success {
					w.Write(first[:23])
					w.(http.Flusher).Flush()
					w.Write(tc.body[23 : len(first)+1])
					w.(http.Flusher).Flush()
					select {
					case <-delivered:
					case <-r.Context().Done():
						return
					}
					w.Write(last)
				} else {
					w.Write(tc.body)
				}
			}))
			defer server.Close()
			client, err := NewRegionalStreamClient([]string{server.URL}, "token", RegionalScope{"acme", "shop", "dev", "core"}, 3*time.Second)
			if err != nil {
				t.Fatal(err)
			}
			cursor := StreamCursor{"5", 7}
			if tc.name == "generation" {
				cursor.ResourceGeneration = "4"
			}
			count := 0
			stop := errors.New("stop")
			err = client.Follow(context.Background(), "orders", 1, cursor, 2, func(frame Document) error {
				count++
				if count == 1 {
					close(delivered)
				}
				if tc.name == "cancel" {
					return stop
				}
				if tc.success && frame["next_offset"] != []string{"7", "10"}[count-1] {
					t.Error("bad cursor")
				}
				return nil
			})
			if (err == nil) != tc.success || count != tc.count || calls.Load() > 1 || tc.name == "generation" && calls.Load() != 0 || tc.name == "cancel" && !errors.Is(err, stop) {
				t.Fatalf("calls=%d delivered=%d err=%v", calls.Load(), count, err)
			}
		})
	}
}
