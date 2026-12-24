package memory

import (
	"context"
	"reflect"
	"testing"

	"github.com/claudioed/network-inventory-planning/internal/domain/transfer"
)

func TestTransferStoreListDispatchWithheld(t *testing.T) {
	s := NewTransferStore()
	s.rows["trf-b"] = transfer.Snapshot{ID: "trf-b", State: transfer.StatePicked, DispatchWithheld: true}
	s.rows["trf-a"] = transfer.Snapshot{ID: "trf-a", State: transfer.StatePicked, DispatchWithheld: true}
	s.rows["trf-c"] = transfer.Snapshot{ID: "trf-c", State: transfer.StatePicked}
	s.rows["trf-d"] = transfer.Snapshot{ID: "trf-d", State: transfer.StateInTransit, DispatchWithheld: true}

	got, err := s.ListDispatchWithheld(context.Background(), 10)
	if err != nil {
		t.Fatal(err)
	}
	if want := []transfer.TransferID{"trf-a", "trf-b"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	got, _ = s.ListDispatchWithheld(context.Background(), 1)
	if want := []transfer.TransferID{"trf-a"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("limit 1: got %v, want %v", got, want)
	}
}

func TestTransferStoreKeepsTheWithheldFlag(t *testing.T) {
	trf := transfer.Rehydrate(transfer.Snapshot{ID: "trf-1", State: transfer.StatePicked, DispatchWithheld: true})
	if !snapshotOf(trf).DispatchWithheld {
		t.Fatal("snapshotOf dropped the withheld flag")
	}
}
