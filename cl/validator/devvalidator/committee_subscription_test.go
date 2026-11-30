package devvalidator

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/common/log/v3"
)

// The beacon node learns which validators this client runs from their committee subscriptions, once an epoch.
func TestTheValidatorSubscribesItsCommitteesOncePerEpoch(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	var (
		mu   sync.Mutex
		subs [][]*cltypes.BeaconCommitteeSubscription
	)
	mux := http.NewServeMux()
	mux.HandleFunc("/eth/v1/validator/duties/attester/", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"data":[
			{"pubkey":"0x00","validator_index":"16","slot":"40","committee_index":"2","committee_length":"8","committees_at_slot":"4","validator_committee_index":"1"},
			{"pubkey":"0x00","validator_index":"17","slot":"45","committee_index":"0","committee_length":"8","committees_at_slot":"4","validator_committee_index":"3"}]}`))
	})
	mux.HandleFunc("POST /eth/v1/validator/beacon_committee_subscriptions", func(w http.ResponseWriter, r *http.Request) {
		var req []*cltypes.BeaconCommitteeSubscription
		require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
		mu.Lock()
		subs = append(subs, req)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	service := &Service{client: NewBeaconClient(server.URL), cfg: &cfg, logger: log.New()}

	for slot := uint64(32); slot < 40; slot++ {
		service.maybeAttest(t.Context(), slot)
	}

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, [][]*cltypes.BeaconCommitteeSubscription{{
		{ValidatorIndex: 16, CommitteeIndex: 2, CommitteesAtSlot: 4, Slot: 40},
		{ValidatorIndex: 17, CommitteeIndex: 0, CommitteesAtSlot: 4, Slot: 45},
	}}, subs)
}
