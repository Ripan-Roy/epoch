package regional

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"epoch.local/epoch/control/internal/resources"
)

func TestHTTPAuthorityRejectsResponseAboveCatalogEnvelopeBound(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		_, _ = writer.Write(bytes.Repeat([]byte("x"), maxAuthorityResponseBytes+1))
	}))
	t.Cleanup(server.Close)
	authority, err := NewHTTPAuthority([]string{server.URL}, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = authority.requestEndpoint(
		t.Context(), authority.endpoints[0], http.MethodGet, "/oversized", nil,
	)
	if err == nil || !strings.Contains(err.Error(), "response exceeded") {
		t.Fatalf("requestEndpoint() error = %v", err)
	}
}

func TestHTTPAuthorityAppliesThroughAvailableNodeAndObservesPlacement(t *testing.T) {
	var mu sync.Mutex
	var received map[string]any
	servers := make([]*httptest.Server, 0, 3)
	for node := 1; node <= 3; node++ {
		node := node
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			switch {
			case request.Method == http.MethodPut:
				if node == 1 {
					writeAuthorityJSON(writer, http.StatusConflict, map[string]any{
						"code": "not_leader", "message": "retry another node",
					})
					return
				}
				mu.Lock()
				defer mu.Unlock()
				if err := json.NewDecoder(request.Body).Decode(&received); err != nil {
					t.Errorf("decode request: %v", err)
				}
				writeAuthorityJSON(writer, http.StatusCreated, appliedDocument(2, 3))
			case request.Method == http.MethodGet:
				writeAuthorityJSON(
					writer,
					http.StatusOK,
					routeResponseDocument(node, 2, 2, request.URL.Path),
				)
			default:
				t.Errorf("unexpected request: %s %s", request.Method, request.URL.Path)
				http.Error(writer, "unexpected", http.StatusInternalServerError)
			}
		}))
		servers = append(servers, server)
		t.Cleanup(server.Close)
	}
	authority, err := NewHTTPAuthority(serverURLs(servers), nil)
	if err != nil {
		t.Fatalf("NewHTTPAuthority() error = %v", err)
	}

	observation, err := authority.Apply(t.Context(), AuthorityApplyRequest{
		RequestToken:       "apply-orders",
		Key:                regionalKey(resources.KindStream, "orders"),
		ExpectedGeneration: 1,
		ShardCount:         2,
		ReplicaCount:       3,
		TabletPlacements: []TabletPlacement{
			{ShardIndex: 0, VoterNodeIDs: []uint64{1, 2, 3}},
			{ShardIndex: 1, VoterNodeIDs: []uint64{1, 2, 3}},
		},
		Configuration: map[string]any{
			"shard_count": 2,
			"max_entries": 64,
			"eviction":    "all_keys_lru",
		},
		Governance: &resources.ResourceGovernance{
			Owner:          "team:payments",
			CostCenter:     "cc-1042",
			Classification: resources.ClassificationConfidential,
			Tags:           map[string]string{"service": "checkout"},
		},
	})
	if err != nil {
		t.Fatalf("Apply() error = %v", err)
	}
	if received["request_token"] != "apply-orders" ||
		received["expected_generation"] != "1" ||
		received["shard_count"] != float64(2) ||
		received["replica_count"] != float64(3) ||
		received["configuration"].(map[string]any)["eviction"] != "all_keys_lru" ||
		len(received["tablet_placements"].([]any)) != 2 ||
		received["governance"].(map[string]any)["owner"] != "team:payments" ||
		received["governance"].(map[string]any)["classification"] != "confidential" {
		t.Fatalf("request body = %#v", received)
	}
	if observation.Generation != 2 || len(observation.Tablets) != 2 {
		t.Fatalf("observation = %+v", observation)
	}
	for _, tablet := range observation.Tablets {
		if !slices.Equal(tablet.VoterNodeIDs, []uint64{1, 2, 3}) || tablet.LeaderNodeID != 2 {
			t.Fatalf("tablet placement = %+v", tablet)
		}
	}
}

func TestHTTPAuthorityCollectsCompleteAuthenticatedTopologyInventory(t *testing.T) {
	const token = "regional-control-token"
	servers := make([]*httptest.Server, 0, 3)
	for node := 1; node <= 3; node++ {
		node := node
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			if request.URL.Path != "/experimental/v1/regional/topology" {
				t.Errorf("path = %s", request.URL.Path)
			}
			if request.Header.Get("authorization") != "Bearer "+token {
				t.Errorf("authorization header was not propagated")
			}
			writeAuthorityJSON(writer, http.StatusOK, map[string]any{
				"node_id":                  strconv.Itoa(node),
				"region":                   "ap-south",
				"zone":                     "ap-south-1" + string(rune('a'+node-1)),
				"rack":                     "rack-" + strconv.Itoa(node),
				"node_class":               "general-purpose",
				"consensus_voter_node_ids": []string{"1", "2", "3"},
				"capacity": map[string]any{
					"max_consensus_groups":       16,
					"used_consensus_groups":      node,
					"available_consensus_groups": 16 - node,
				},
			})
		}))
		servers = append(servers, server)
		t.Cleanup(server.Close)
	}
	authority, err := NewAuthenticatedHTTPAuthority(serverURLs(servers), nil, token)
	if err != nil {
		t.Fatalf("NewAuthenticatedHTTPAuthority() error = %v", err)
	}

	inventory, err := authority.Inventory(t.Context())
	if err != nil {
		t.Fatalf("Inventory() error = %v", err)
	}
	if len(inventory.Nodes) != 3 || inventory.Nodes[1].NodeID != 2 ||
		inventory.Nodes[1].Zone != "ap-south-1b" ||
		inventory.Nodes[1].Rack != "rack-2" ||
		inventory.Nodes[1].AvailableConsensusGroups != 14 {
		t.Fatalf("inventory = %+v", inventory)
	}
}

func TestHTTPAuthorityInventoryFailsClosedOnPartialEvidence(t *testing.T) {
	healthy := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writeAuthorityJSON(writer, http.StatusOK, map[string]any{
			"node_id": "1", "region": "local", "zone": "local-a", "node_class": "general",
			"consensus_voter_node_ids": []string{"1", "2", "3"},
			"capacity": map[string]any{
				"max_consensus_groups": 16, "used_consensus_groups": 1,
				"available_consensus_groups": 15,
			},
		})
	}))
	unavailable := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writeAuthorityJSON(writer, http.StatusServiceUnavailable, map[string]any{
			"code": "topology_unavailable",
		})
	}))
	t.Cleanup(healthy.Close)
	t.Cleanup(unavailable.Close)
	authority, err := NewHTTPAuthority([]string{healthy.URL, unavailable.URL}, nil)
	if err != nil {
		t.Fatalf("NewHTTPAuthority() error = %v", err)
	}

	_, err = authority.Inventory(t.Context())
	if err == nil || !IsRetryable(err) {
		t.Fatalf("Inventory() error = %v, want retryable partial inventory failure", err)
	}
}

func TestHTTPAuthorityClassifiesFollowerResponsesAsRetryable(t *testing.T) {
	servers := make([]*httptest.Server, 0, 2)
	for range 2 {
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
			writeAuthorityJSON(writer, http.StatusConflict, map[string]any{
				"code": "not_leader", "message": "leader election is in progress",
			})
		}))
		servers = append(servers, server)
		t.Cleanup(server.Close)
	}
	authority, err := NewHTTPAuthority(serverURLs(servers), nil)
	if err != nil {
		t.Fatalf("NewHTTPAuthority() error = %v", err)
	}

	_, err = authority.Apply(t.Context(), AuthorityApplyRequest{
		RequestToken: "apply-during-election",
		Key:          regionalKey(resources.KindStream, "orders"),
		ShardCount:   1,
		ReplicaCount: 3,
	})
	if err == nil || !IsRetryable(err) {
		t.Fatalf("Apply() error = %v, want retryable follower response", err)
	}
}

func TestHTTPAuthorityPlansMembershipWithGenerationAndEpochFences(t *testing.T) {
	key := regionalKey(resources.KindStream, "orders")
	var received map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == http.MethodGet {
			route := routeResponseDocument(1, 1, 7, request.URL.Path)
			route["voter_node_ids"] = []string{"2", "3", "4"}
			writeAuthorityJSON(writer, http.StatusOK, route)
			return
		}
		if request.Method != http.MethodPost || request.URL.Path != catalogTabletMembershipPath(10) {
			t.Fatalf("request = %s %s", request.Method, request.URL.Path)
		}
		if err := json.NewDecoder(request.Body).Decode(&received); err != nil {
			t.Errorf("decode request: %v", err)
		}
		document := appliedDocument(7, 3)
		tablet := document["mutation"].(map[string]any)["resource"].(map[string]any)["tablets"].([]map[string]any)[0]
		tablet["bootstrap_voter_node_ids"] = []string{"1", "2", "3"}
		tablet["target_voter_node_ids"] = []string{"2", "3", "4"}
		writeAuthorityJSON(writer, http.StatusAccepted, document)
	}))
	t.Cleanup(server.Close)
	authority, err := NewHTTPAuthority([]string{server.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}

	observation, err := authority.PlanMembership(t.Context(), AuthorityMembershipPlanRequest{
		RequestToken:               "repair-10",
		Key:                        key,
		TabletID:                   10,
		ExpectedTabletEpoch:        4,
		ExpectedResourceGeneration: 7,
		TargetVoterNodeIDs:         []uint64{2, 3, 4},
	})
	if err != nil {
		t.Fatalf("PlanMembership() error = %v", err)
	}
	if received["request_token"] != "repair-10" ||
		received["expected_tablet_epoch"] != "4" ||
		received["expected_resource_generation"] != "7" ||
		len(received["target_voter_node_ids"].([]any)) != 3 ||
		observation.Generation != 7 ||
		!slices.Equal(observation.Tablets[0].TargetVoterNodeIDs, []uint64{2, 3, 4}) {
		t.Fatalf("request = %#v, observation = %+v", received, observation)
	}
}

func TestHTTPAuthorityReplaysCompletedManagedMembershipBeforeResubmitting(t *testing.T) {
	key := regionalKey(resources.KindStream, "orders")
	var mu sync.Mutex
	var posted bool
	var posts int
	var operationToken string
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case request.Method == http.MethodGet &&
			strings.HasPrefix(request.URL.Path, controlOperationsPath+"/"):
			if !posted {
				writeAuthorityJSON(writer, http.StatusNotFound, map[string]any{
					"code": "catalog_not_found", "message": "operation was not found",
				})
				return
			}
			writeAuthorityJSON(writer, http.StatusOK, map[string]any{
				"request_token":       operationToken,
				"proposal_id":         "41",
				"state":               "succeeded",
				"resource_names":      []any{controlName(key)},
				"mutation":            map[string]any{"kind": "applied"},
				"first_change_cursor": "0",
				"last_change_cursor":  "0",
			})
		case request.Method == http.MethodGet && request.URL.Path == regionalTopologyPath:
			writeAuthorityJSON(writer, http.StatusOK, map[string]any{
				"node_id": "1", "region": "local", "zone": "local-a", "rack": "rack-a",
				"node_class": "general-purpose", "consensus_voter_node_ids": []string{"1"},
				"capacity": map[string]any{
					"max_consensus_groups": 16, "used_consensus_groups": 1,
					"available_consensus_groups": 15,
				},
			})
		case request.Method == http.MethodGet && request.URL.Path == regionalControlAllocationsPath:
			writeAuthorityJSON(writer, http.StatusOK, map[string]any{
				"allocations": []any{map[string]any{"node_id": "1", "catalog_groups": 1}},
			})
		case request.Method == http.MethodPost &&
			request.URL.Path == regionalControlMembershipPath+"10/membership":
			var body map[string]any
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
				t.Errorf("decode managed membership: %v", err)
			}
			operationToken, _ = body["request_token"].(string)
			posted = true
			posts++
			document := appliedDocument(7, 3)
			tablet := document["mutation"].(map[string]any)["resource"].(map[string]any)["tablets"].([]map[string]any)[0]
			tablet["bootstrap_voter_node_ids"] = []string{"1", "2", "3"}
			tablet["target_voter_node_ids"] = []string{"2", "3", "4"}
			writeAuthorityJSON(writer, http.StatusAccepted, document)
		case request.Method == http.MethodGet && request.URL.Path == catalogResourcePath(key):
			resource := resourceDocument(7, 3)
			tablet := resource["tablets"].([]map[string]any)[0]
			tablet["bootstrap_voter_node_ids"] = []string{"1", "2", "3"}
			tablet["target_voter_node_ids"] = []string{"2", "3", "4"}
			writeAuthorityJSON(writer, http.StatusOK, resource)
		case request.Method == http.MethodGet && strings.Contains(request.URL.Path, "/shards/"):
			writeAuthorityJSON(writer, http.StatusOK, routeResponseDocument(1, 1, 7, request.URL.Path))
		default:
			t.Errorf("unexpected request: %s %s", request.Method, request.URL.Path)
			http.Error(writer, "unexpected", http.StatusInternalServerError)
		}
	}))
	t.Cleanup(server.Close)
	authority, err := NewHTTPAuthority([]string{server.URL}, nil)
	if err != nil {
		t.Fatal(err)
	}

	first := AuthorityManagedMembershipPlanRequest{
		AuthorityMembershipPlanRequest: AuthorityMembershipPlanRequest{
			RequestToken:               "repair-orders-generation-2",
			Key:                        key,
			TabletID:                   10,
			ExpectedTabletEpoch:        1,
			ExpectedResourceGeneration: 7,
			TargetVoterNodeIDs:         []uint64{2, 3, 4},
		},
		DesiredGeneration: 2,
		Lease:             AuthorityControlLease{OwnerID: "epoch-control-0", Fence: 4, NowMS: 100},
	}
	if _, err := authority.PlanManagedMembership(t.Context(), first); err != nil {
		t.Fatalf("first PlanManagedMembership() error = %v", err)
	}
	second := first
	observation, err := authority.PlanManagedMembership(t.Context(), second)
	if err != nil {
		t.Fatalf("replayed PlanManagedMembership() error = %v", err)
	}
	if posts != 1 {
		t.Fatalf("managed membership POSTs = %d, want one", posts)
	}
	if len(observation.Tablets) != 2 ||
		!slices.Equal(observation.Tablets[0].TargetVoterNodeIDs, []uint64{2, 3, 4}) {
		t.Fatalf("replayed observation = %+v", observation)
	}
}

func TestHTTPAuthorityRetriesManagedMembershipWithFreshCapacityEvidence(t *testing.T) {
	key := regionalKey(resources.KindStream, "orders")
	var (
		posts      int
		firstToken string
		tokens     []string
	)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch {
		case request.Method == http.MethodGet && strings.HasPrefix(request.URL.Path, controlOperationsPath+"/"):
			token := strings.TrimPrefix(request.URL.Path, controlOperationsPath+"/")
			if posts > 0 && token == firstToken {
				writeAuthorityJSON(writer, http.StatusOK, map[string]any{
					"request_token": token,
					"state":         "failed",
					"resource_names": []any{
						controlName(key),
					},
					"mutation": map[string]any{
						"kind": "rejected", "code": "capacity_exceeded", "message": "capacity exhausted",
					},
				})
				return
			}
			writeAuthorityJSON(writer, http.StatusNotFound, map[string]any{
				"code": "catalog_not_found", "message": "operation was not found",
			})
		case request.Method == http.MethodGet && request.URL.Path == regionalTopologyPath:
			used := 16
			if posts > 0 {
				used = 1
			}
			writeAuthorityJSON(writer, http.StatusOK, map[string]any{
				"node_id": "1", "region": "local", "zone": "local-a", "rack": "rack-a",
				"node_class": "general-purpose", "consensus_voter_node_ids": []string{"1"},
				"capacity": map[string]any{
					"max_consensus_groups": 16, "used_consensus_groups": used,
					"available_consensus_groups": 16 - used,
				},
			})
		case request.Method == http.MethodGet && request.URL.Path == regionalControlAllocationsPath:
			writeAuthorityJSON(writer, http.StatusOK, map[string]any{
				"allocations": []any{map[string]any{"node_id": "1", "catalog_groups": 1}},
			})
		case request.Method == http.MethodPost &&
			request.URL.Path == regionalControlMembershipPath+"10/membership":
			var body managedMembershipAuthorityBody
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
				t.Errorf("decode managed membership: %v", err)
			}
			posts++
			tokens = append(tokens, body.RequestToken)
			if posts == 1 {
				firstToken = body.RequestToken
				writeAuthorityJSON(writer, http.StatusConflict, map[string]any{
					"code": "capacity_exceeded", "message": "capacity exhausted",
				})
				return
			}
			document := appliedDocument(7, 3)
			writeAuthorityJSON(writer, http.StatusAccepted, document)
		case request.Method == http.MethodGet && strings.Contains(request.URL.Path, "/shards/"):
			writeAuthorityJSON(writer, http.StatusOK, routeResponseDocument(1, 1, 7, request.URL.Path))
		default:
			t.Errorf("unexpected request: %s %s", request.Method, request.URL.Path)
			http.Error(writer, "unexpected", http.StatusInternalServerError)
		}
	}))
	defer server.Close()
	authority, err := NewHTTPAuthority([]string{server.URL}, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	request := AuthorityManagedMembershipPlanRequest{
		AuthorityMembershipPlanRequest: AuthorityMembershipPlanRequest{
			RequestToken:               "repair-orders-generation-2",
			Key:                        key,
			TabletID:                   10,
			ExpectedTabletEpoch:        1,
			ExpectedResourceGeneration: 7,
			TargetVoterNodeIDs:         []uint64{1, 2, 3},
		},
		DesiredGeneration: 2,
		Lease:             AuthorityControlLease{OwnerID: "epoch-control-0", Fence: 4, NowMS: 100},
	}
	if _, err := authority.PlanManagedMembership(t.Context(), request); err == nil {
		t.Fatal("first capacity-exhausted membership plan unexpectedly succeeded")
	}
	if _, err := authority.PlanManagedMembership(t.Context(), request); err != nil {
		t.Fatalf("recovered PlanManagedMembership() error = %v", err)
	}
	if posts != 2 || len(tokens) != 2 || tokens[0] == tokens[1] {
		t.Fatalf("managed membership attempts = %d, tokens = %v", posts, tokens)
	}
}

func TestHTTPAuthorityRetriesManagedAdmissionWithFreshCapacityEvidence(t *testing.T) {
	key := regionalKey(resources.KindStream, "orders")
	var (
		posts      int
		firstToken string
		tokens     []string
	)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch {
		case request.Method == http.MethodGet && strings.HasPrefix(request.URL.Path, controlOperationsPath+"/"):
			token := strings.TrimPrefix(request.URL.Path, controlOperationsPath+"/")
			if posts > 0 && token == firstToken {
				writeAuthorityJSON(writer, http.StatusOK, map[string]any{
					"request_token": token,
					"state":         "failed",
					"resource_names": []any{
						controlName(key),
					},
					"mutation": map[string]any{
						"kind": "rejected", "code": "capacity_exceeded", "message": "capacity exhausted",
					},
				})
				return
			}
			writeAuthorityJSON(writer, http.StatusNotFound, map[string]any{
				"code": "catalog_not_found", "message": "operation was not found",
			})
		case request.Method == http.MethodGet && request.URL.Path == catalogResourcePath(key):
			writeAuthorityJSON(writer, http.StatusNotFound, map[string]any{
				"code": "catalog_not_found", "message": "resource was not found",
			})
		case request.Method == http.MethodGet && request.URL.Path == regionalTopologyPath:
			available := 0
			used := 16
			if posts > 0 {
				available = 15
				used = 1
			}
			writeAuthorityJSON(writer, http.StatusOK, map[string]any{
				"node_id": "1", "region": "local", "zone": "local-a", "rack": "rack-a",
				"node_class": "general-purpose", "consensus_voter_node_ids": []string{"1"},
				"capacity": map[string]any{
					"max_consensus_groups": 16, "used_consensus_groups": used,
					"available_consensus_groups": available,
				},
			})
		case request.Method == http.MethodGet && request.URL.Path == regionalControlAllocationsPath:
			writeAuthorityJSON(writer, http.StatusOK, map[string]any{
				"allocations": []any{map[string]any{"node_id": "1", "catalog_groups": 1}},
			})
		case request.Method == http.MethodPost && request.URL.Path == regionalControlReconcilePath:
			var body managedReconcileAuthorityBody
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
				t.Errorf("decode managed reconcile: %v", err)
			}
			posts++
			tokens = append(tokens, body.RequestToken)
			if posts == 1 {
				firstToken = body.RequestToken
				writeAuthorityJSON(writer, http.StatusConflict, map[string]any{
					"code": "capacity_exceeded", "message": "capacity exhausted",
				})
				return
			}
			document := resourceDocument(1, 1)
			writeAuthorityJSON(writer, http.StatusCreated, map[string]any{
				"mutation": map[string]any{
					"kind": "managed_reconciled", "resources": []any{document},
				},
			})
		case request.Method == http.MethodGet && strings.Contains(request.URL.Path, "/shards/"):
			writeAuthorityJSON(writer, http.StatusOK, routeResponseDocument(1, 1, 1, request.URL.Path))
		default:
			t.Errorf("unexpected request: %s %s", request.Method, request.URL.Path)
			http.Error(writer, "unexpected", http.StatusInternalServerError)
		}
	}))
	defer server.Close()
	authority, err := NewHTTPAuthority([]string{server.URL}, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	request := AuthorityManagedApplyRequest{
		AuthorityApplyRequest: AuthorityApplyRequest{
			RequestToken: "reconcile-orders-generation-1", Key: key,
			ExpectedGeneration: 0, ShardCount: 1, ReplicaCount: 1,
			TabletPlacements: []TabletPlacement{{ShardIndex: 0, VoterNodeIDs: []uint64{1}}},
		},
		DesiredGeneration: 1,
		Lease:             AuthorityControlLease{OwnerID: "epoch-control-0", Fence: 1, NowMS: 100},
	}
	if _, err := authority.ApplyManaged(t.Context(), request); err == nil {
		t.Fatal("first capacity-exhausted admission unexpectedly succeeded")
	}
	request.Lease.NowMS = 200
	if _, err := authority.ApplyManaged(t.Context(), request); err != nil {
		t.Fatalf("recovered ApplyManaged() error = %v", err)
	}
	if posts != 2 || len(tokens) != 2 || tokens[0] == tokens[1] {
		t.Fatalf("managed admission attempts = %d, tokens = %v", posts, tokens)
	}
}

func TestHTTPAuthorityRecoversACommittedManagedApplyFromMaterializedState(t *testing.T) {
	key := regionalKey(resources.KindStream, "orders")
	posts := 0
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch {
		case request.Method == http.MethodGet && request.URL.Path == catalogResourcePath(key):
			resource := resourceDocument(2, 1)
			resource["workload_profile"] = "stream_log"
			resource["shard_count"] = 1
			resource["tablets"] = resource["tablets"].([]map[string]any)[:1]
			writeAuthorityJSON(writer, http.StatusOK, resource)
		case request.Method == http.MethodGet && strings.Contains(request.URL.Path, "/shards/"):
			route := routeResponseDocument(1, 1, 2, request.URL.Path)
			route["voter_node_ids"] = []string{"1"}
			writeAuthorityJSON(writer, http.StatusOK, route)
		case request.Method == http.MethodPost:
			posts++
			t.Errorf("converged materialization was resubmitted: %s", request.URL.Path)
			writer.WriteHeader(http.StatusInternalServerError)
		default:
			t.Errorf("unexpected request: %s %s", request.Method, request.URL.Path)
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	authority, err := NewHTTPAuthority([]string{server.URL}, server.Client())
	if err != nil {
		t.Fatal(err)
	}

	observation, err := authority.ApplyManaged(t.Context(), AuthorityManagedApplyRequest{
		AuthorityApplyRequest: AuthorityApplyRequest{
			RequestToken: "reconcile-orders-generation-2", Key: key,
			ExpectedGeneration: 1, ShardCount: 1, ReplicaCount: 1,
			TabletPlacements: []TabletPlacement{{ShardIndex: 0, VoterNodeIDs: []uint64{1}}},
		},
		DesiredGeneration: 2,
		Lease:             AuthorityControlLease{OwnerID: "epoch-control-0", Fence: 1, NowMS: 200},
	})
	if err != nil || observation.Generation != 2 || posts != 0 {
		t.Fatalf("ApplyManaged() = %+v, %v, posts = %d", observation, err, posts)
	}
}

func TestHTTPAuthorityObserveReturnsTruthfulIncompletePlacement(t *testing.T) {
	var servers []*httptest.Server
	for node := 1; node <= 3; node++ {
		node := node
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			if request.URL.Path == catalogResourcePath(regionalKey(resources.KindQueue, "jobs")) {
				writeAuthorityJSON(writer, http.StatusOK, resourceDocument(1, 3))
				return
			}
			if node == 3 {
				writeAuthorityJSON(writer, http.StatusServiceUnavailable, map[string]any{
					"code": "route_unavailable",
				})
				return
			}
			writeAuthorityJSON(
				writer,
				http.StatusOK,
				routeResponseDocument(node, 1, 1, request.URL.Path),
			)
		}))
		servers = append(servers, server)
		t.Cleanup(server.Close)
	}
	authority, err := NewHTTPAuthority(serverURLs(servers), nil)
	if err != nil {
		t.Fatalf("NewHTTPAuthority() error = %v", err)
	}

	observation, err := authority.Observe(
		t.Context(),
		regionalKey(resources.KindQueue, "jobs"),
	)
	if err != nil {
		t.Fatalf("Observe() error = %v", err)
	}
	if !slices.Equal(observation.Tablets[0].VoterNodeIDs, []uint64{1, 2, 3}) ||
		!slices.Equal(observation.Tablets[0].ReachableVoterNodeIDs, []uint64{1, 2}) ||
		observation.Tablets[0].LeaderNodeID != 1 {
		t.Fatalf("incomplete placement was overclaimed: %+v", observation.Tablets[0])
	}
}

func TestHTTPAuthorityPreservesCatalogMembershipTransitionIdentity(t *testing.T) {
	key := regionalKey(resources.KindStream, "orders")
	resource := resourceDocument(1, 3)
	tablets := resource["tablets"].([]map[string]any)[:1]
	tablets[0]["bootstrap_voter_node_ids"] = []string{"1", "2", "3"}
	tablets[0]["target_voter_node_ids"] = []string{"1", "2", "4"}
	resource["tablets"] = tablets
	servers := make([]*httptest.Server, 0, 4)
	for node := 1; node <= 4; node++ {
		node := node
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			if request.URL.Path == catalogResourcePath(key) {
				writeAuthorityJSON(writer, http.StatusOK, resource)
				return
			}
			route := routeResponseDocument(node, 1, 1, request.URL.Path)
			route["voter_node_ids"] = []string{"1", "2", "4"}
			writeAuthorityJSON(writer, http.StatusOK, route)
		}))
		servers = append(servers, server)
		t.Cleanup(server.Close)
	}
	authority, err := NewHTTPAuthority(serverURLs(servers), nil)
	if err != nil {
		t.Fatalf("NewHTTPAuthority() error = %v", err)
	}

	observation, err := authority.Observe(t.Context(), key)
	if err != nil {
		t.Fatalf("Observe() error = %v", err)
	}
	if len(observation.Tablets) != 1 ||
		!slices.Equal(observation.Tablets[0].AssignedNodeIDs, []uint64{1, 2, 3}) ||
		!slices.Equal(observation.Tablets[0].BootstrapVoterNodeIDs, []uint64{1, 2, 3}) ||
		!slices.Equal(observation.Tablets[0].TargetVoterNodeIDs, []uint64{1, 2, 4}) ||
		!slices.Equal(observation.Tablets[0].VoterNodeIDs, []uint64{1, 2, 4}) ||
		!slices.Equal(observation.Tablets[0].ReachableVoterNodeIDs, []uint64{1, 2, 4}) {
		t.Fatalf("membership transition observation = %+v", observation)
	}
}

func TestHTTPAuthorityClassifiesDefinitiveCatalogConflict(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writeAuthorityJSON(writer, http.StatusConflict, map[string]any{
			"code":    "catalog_conflict",
			"message": "expected generation 1, found 2",
		})
	}))
	t.Cleanup(server.Close)
	authority, err := NewHTTPAuthority([]string{server.URL}, nil)
	if err != nil {
		t.Fatalf("NewHTTPAuthority() error = %v", err)
	}
	_, err = authority.Apply(t.Context(), AuthorityApplyRequest{
		RequestToken: "conflict",
		Key:          regionalKey(resources.KindCache, "sessions"),
		ShardCount:   1,
		ReplicaCount: 3,
	})
	if err == nil || IsRetryable(err) {
		t.Fatalf("Apply() error = %v, want definitive conflict", err)
	}
}

func TestHTTPAuthorityDeletesWithGenerationFence(t *testing.T) {
	var received map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodDelete {
			t.Errorf("method = %s, want DELETE", request.Method)
		}
		if err := json.NewDecoder(request.Body).Decode(&received); err != nil {
			t.Errorf("decode request: %v", err)
		}
		writeAuthorityJSON(writer, http.StatusOK, map[string]any{
			"mutation": map[string]any{
				"kind":       "deleted",
				"generation": "2",
				"deleted":    true,
			},
		})
	}))
	t.Cleanup(server.Close)
	authority, err := NewHTTPAuthority([]string{server.URL}, nil)
	if err != nil {
		t.Fatalf("NewHTTPAuthority() error = %v", err)
	}
	deleted, err := authority.Delete(t.Context(), AuthorityDeleteRequest{
		RequestToken:       "delete-orders",
		Key:                regionalKey(resources.KindStream, "orders"),
		ExpectedGeneration: 1,
	})
	if err != nil {
		t.Fatalf("Delete() error = %v", err)
	}
	if !deleted.Deleted || deleted.Generation != 2 ||
		received["request_token"] != "delete-orders" ||
		received["expected_generation"] != "1" {
		t.Fatalf("Delete() = %+v, body = %#v", deleted, received)
	}
}

func TestAuthenticatedHTTPAuthoritySendsBearerToEveryRegionalRequest(t *testing.T) {
	const token = "regional-control-test-token"
	var requests int
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests++
		if got := request.Header.Get("Authorization"); got != "Bearer "+token {
			t.Errorf("Authorization = %q", got)
			writeAuthorityJSON(writer, http.StatusUnauthorized, map[string]any{
				"code": "unauthenticated", "message": "bearer credential required",
			})
			return
		}
		if request.URL.Path == catalogResourcePath(regionalKey(resources.KindQueue, "jobs")) {
			writeAuthorityJSON(writer, http.StatusOK, resourceDocument(1, 3))
			return
		}
		writeAuthorityJSON(
			writer,
			http.StatusOK,
			routeResponseDocument(1, 1, 1, request.URL.Path),
		)
	}))
	t.Cleanup(server.Close)
	authority, err := NewAuthenticatedHTTPAuthority([]string{server.URL}, nil, token)
	if err != nil {
		t.Fatalf("NewAuthenticatedHTTPAuthority() error = %v", err)
	}
	if _, err := authority.Observe(
		t.Context(),
		regionalKey(resources.KindQueue, "jobs"),
	); err != nil {
		t.Fatalf("Observe() error = %v", err)
	}
	if requests != 3 {
		t.Fatalf("regional requests = %d, want catalog plus two routes", requests)
	}
}

func TestAuthenticatedHTTPAuthorityRejectsUnsafeBearerTokens(t *testing.T) {
	for _, token := range []string{"", " ", "contains whitespace", "contains\nnewline"} {
		if _, err := NewAuthenticatedHTTPAuthority(
			[]string{"http://127.0.0.1:7601"},
			nil,
			token,
		); err == nil {
			t.Fatalf("NewAuthenticatedHTTPAuthority(token=%q) succeeded", token)
		}
	}
}

func TestHTTPAuthorityRejectsUnsafeOrEmptyEndpoints(t *testing.T) {
	for _, endpoints := range [][]string{
		nil,
		{"ftp://region.example"},
		{"https://user@region.example"},
		{"https://region.example/path"},
		{"https://region.example?query=true"},
	} {
		if _, err := NewHTTPAuthority(endpoints, nil); err == nil {
			t.Fatalf("NewHTTPAuthority(%v) succeeded", endpoints)
		}
	}
}

func serverURLs(servers []*httptest.Server) []string {
	result := make([]string, len(servers))
	for index, server := range servers {
		result[index] = server.URL
	}
	return result
}

func appliedDocument(generation uint64, replicas uint16) map[string]any {
	return map[string]any{
		"mutation": map[string]any{
			"kind":     "applied",
			"resource": resourceDocument(generation, replicas),
		},
	}
}

func resourceDocument(generation uint64, replicas uint16) map[string]any {
	voters := make([]string, replicas)
	for index := range voters {
		voters[index] = strconv.Itoa(index + 1)
	}
	return map[string]any{
		"generation":    generationString(generation),
		"replica_count": replicas,
		"tablets": []map[string]any{
			{
				"tablet_id":           "10",
				"consensus_group_id":  "20",
				"shard_index":         0,
				"tablet_epoch":        "1",
				"resource_generation": generationString(generation),
				"replica_count":       replicas,
				"voter_node_ids":      voters,
			},
			{
				"tablet_id":           "11",
				"consensus_group_id":  "21",
				"shard_index":         1,
				"tablet_epoch":        "1",
				"resource_generation": generationString(generation),
				"replica_count":       replicas,
				"voter_node_ids":      voters,
			},
		},
	}
}

func routeResponseDocument(node, leader int, generation uint64, path string) map[string]any {
	tabletID := uint64(10)
	groupID := uint64(20)
	if strings.HasSuffix(path, "/shards/1") {
		tabletID++
		groupID++
	}
	return map[string]any{
		"resource_generation": generationString(generation),
		"tablet_id":           generationString(tabletID),
		"consensus_group_id":  generationString(groupID),
		"tablet_epoch":        "1",
		"local_node_id":       generationString(uint64(node)),
		"leader_node_id":      generationString(uint64(leader)),
		"voter_node_ids":      []string{"1", "2", "3"},
		"accepts_writes":      node == leader,
	}
}

func generationString(value uint64) string {
	return strconv.FormatUint(value, 10)
}

func writeAuthorityJSON(writer http.ResponseWriter, status int, document any) {
	writer.Header().Set("content-type", "application/json")
	writer.WriteHeader(status)
	if err := json.NewEncoder(writer).Encode(document); err != nil {
		panic(err)
	}
}

func TestControlReadFailsOverOnLostBarrierButPreservesConflicts(t *testing.T) {
	for _, tc := range []struct {
		code   string
		status int
	}{
		{"read_barrier_unavailable", http.StatusServiceUnavailable},
		{"proposal_conflict", http.StatusConflict},
		{"catalog_conflict", http.StatusConflict},
	} {
		t.Run(tc.code, func(t *testing.T) {
			first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				writeAuthorityJSON(w, tc.status, map[string]any{"code": tc.code})
			}))
			t.Cleanup(first.Close)
			second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.status == http.StatusConflict || r.Method != http.MethodGet || r.URL.Path != controlLeasePath {
					t.Errorf("unexpected failover: %s %s after %s", r.Method, r.URL.Path, tc.code)
				}
				writeAuthorityJSON(w, http.StatusOK, map[string]any{"owner_id": "new"})
			}))
			t.Cleanup(second.Close)
			authority, err := NewHTTPAuthority([]string{first.URL, second.URL}, nil)
			if err != nil {
				t.Fatal(err)
			}
			body, err := authority.readControlAny(t.Context(), controlLeasePath)
			if tc.status == http.StatusConflict {
				if err == nil || IsRetryable(err) || body != nil {
					t.Fatalf("expected terminal conflict, got %s, %v", body, err)
				}
				return
			}
			if err != nil || strings.TrimSpace(string(body)) != `{"owner_id":"new"}` {
				t.Fatalf("expected new owner's response, got %s, %v", body, err)
			}
		})
	}
}
