package test

import (
	"context"
	"testing"
	"time"

	"github.com/w3nder/whatsmeow-gateway/internal/registry"
)

func TestRegistryPendingInboundIsClaimedOnlyForLiveChannelsWhenDue(t *testing.T) {
	dsn := startPostgresForGateway(t)
	ctx := context.Background()

	store, err := registry.Open(ctx, dsn)
	if err != nil {
		t.Fatalf("registry.Open failed: %v", err)
	}
	t.Cleanup(store.Close)

	past := time.Now().Add(-time.Second)
	rows := []registry.PendingInbound{
		{ChannelID: "chan-a", MessageID: "3EB0A", TenantID: "tenant-1", Info: []byte(`{"ID":"3EB0A"}`), Message: []byte{1}, Delivered: true},
		{ChannelID: "chan-b", MessageID: "3EB0B", TenantID: "tenant-2", Info: []byte(`{"ID":"3EB0B"}`), Message: []byte{2}},
	}
	for _, p := range rows {
		if err := store.SavePendingInbound(ctx, p, past); err != nil {
			t.Fatalf("SavePendingInbound: %v", err)
		}
	}
	if err := store.SavePendingInbound(ctx, registry.PendingInbound{ChannelID: "chan-a", MessageID: "3EB0FUTURE", TenantID: "tenant-1", Info: []byte(`{}`), Message: []byte{}}, time.Now().Add(time.Hour)); err != nil {
		t.Fatalf("SavePendingInbound: %v", err)
	}

	claimed, err := store.ClaimPendingInbound(ctx, []string{"chan-a"}, time.Minute, 10)
	if err != nil {
		t.Fatalf("ClaimPendingInbound: %v", err)
	}
	if len(claimed) != 1 || claimed[0].MessageID != "3EB0A" || claimed[0].TenantID != "tenant-1" || !claimed[0].Delivered || string(claimed[0].Info) != `{"ID":"3EB0A"}` {
		t.Fatalf("expected only the due row of the live channel, got %+v", claimed)
	}

	again, err := store.ClaimPendingInbound(ctx, []string{"chan-a"}, time.Minute, 10)
	if err != nil {
		t.Fatalf("ClaimPendingInbound: %v", err)
	}
	if len(again) != 0 {
		t.Fatalf("a claimed row is leased and must not be claimed twice, got %+v", again)
	}
}

func TestRegistryPendingInboundRetryDeleteAndChannelRemoval(t *testing.T) {
	dsn := startPostgresForGateway(t)
	ctx := context.Background()

	store, err := registry.Open(ctx, dsn)
	if err != nil {
		t.Fatalf("registry.Open failed: %v", err)
	}
	t.Cleanup(store.Close)

	past := time.Now().Add(-time.Second)
	row := registry.PendingInbound{ChannelID: "chan-a", MessageID: "3EB0A", TenantID: "tenant-1", Info: []byte(`{}`), Message: []byte{1}}
	if err := store.SavePendingInbound(ctx, row, past); err != nil {
		t.Fatalf("SavePendingInbound: %v", err)
	}
	if err := store.RetryPendingInbound(ctx, "chan-a", "3EB0A", true, past); err != nil {
		t.Fatalf("RetryPendingInbound: %v", err)
	}
	claimed, err := store.ClaimPendingInbound(ctx, []string{"chan-a"}, time.Minute, 10)
	if err != nil {
		t.Fatalf("ClaimPendingInbound: %v", err)
	}
	if len(claimed) != 1 || claimed[0].Attempts != 1 || !claimed[0].Delivered {
		t.Fatalf("expected one attempt recorded as delivered, got %+v", claimed)
	}

	if err := store.DeletePendingInbound(ctx, "chan-a", "3EB0A"); err != nil {
		t.Fatalf("DeletePendingInbound: %v", err)
	}
	if err := store.SavePendingInbound(ctx, registry.PendingInbound{ChannelID: "chan-a", MessageID: "3EB0B", TenantID: "tenant-1", Info: []byte(`{}`), Message: []byte{1}}, past); err != nil {
		t.Fatalf("SavePendingInbound: %v", err)
	}
	if err := store.Delete(ctx, "chan-a"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	left, err := store.ClaimPendingInbound(ctx, []string{"chan-a"}, time.Minute, 10)
	if err != nil {
		t.Fatalf("ClaimPendingInbound: %v", err)
	}
	if len(left) != 0 {
		t.Fatalf("removing the channel must drop its pending rows, got %+v", left)
	}
}
