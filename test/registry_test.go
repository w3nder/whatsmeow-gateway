package test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/w3nder/whatsmeow-gateway/internal/channelsettings"
	"github.com/w3nder/whatsmeow-gateway/internal/registry"
)

func TestRegistryStoreSaveThenForShardsReturnsOwnedSessions(t *testing.T) {
	dsn := startPostgresForGateway(t)
	ctx := context.Background()

	store, err := registry.Open(ctx, dsn)
	if err != nil {
		t.Fatalf("registry.Open failed: %v", err)
	}
	t.Cleanup(store.Close)

	if err := store.Save(ctx, "channel-owned", "15551234567.0:1@s.whatsapp.net", "tenant-1"); err != nil {
		t.Fatalf("Save(channel-owned) failed: %v", err)
	}
	if err := store.Save(ctx, "channel-foreign", "15559876543.0:1@s.whatsapp.net", "tenant-2"); err != nil {
		t.Fatalf("Save(channel-foreign) failed: %v", err)
	}

	shardOf := map[string]int{"channel-owned": 0, "channel-foreign": 1}
	shardFn := func(channelID string) int { return shardOf[channelID] }

	sessions, err := store.ForShards(ctx, []int{0}, shardFn)
	if err != nil {
		t.Fatalf("ForShards failed: %v", err)
	}
	if len(sessions) != 1 {
		t.Fatalf("expected 1 owned session, got %d: %+v", len(sessions), sessions)
	}
	if sessions[0].ChannelID != "channel-owned" {
		t.Fatalf("expected channel-owned, got %+v", sessions[0])
	}
	if sessions[0].JID != "15551234567.0:1@s.whatsapp.net" {
		t.Fatalf("unexpected jid: %+v", sessions[0])
	}
	if sessions[0].TenantID != "tenant-1" {
		t.Fatalf("unexpected tenant id: %+v", sessions[0])
	}
}

func TestRegistryStoreSaveUpsertsOnConflict(t *testing.T) {
	dsn := startPostgresForGateway(t)
	ctx := context.Background()

	store, err := registry.Open(ctx, dsn)
	if err != nil {
		t.Fatalf("registry.Open failed: %v", err)
	}
	t.Cleanup(store.Close)

	if err := store.Save(ctx, "channel-1", "jid-old@s.whatsapp.net", "tenant-old"); err != nil {
		t.Fatalf("first Save failed: %v", err)
	}
	if err := store.Save(ctx, "channel-1", "jid-new@s.whatsapp.net", "tenant-new"); err != nil {
		t.Fatalf("second Save failed: %v", err)
	}

	sessions, err := store.ForShards(ctx, []int{0}, func(string) int { return 0 })
	if err != nil {
		t.Fatalf("ForShards failed: %v", err)
	}
	if len(sessions) != 1 {
		t.Fatalf("expected the upsert to keep exactly 1 row for channel-1, got %d: %+v", len(sessions), sessions)
	}
	if sessions[0].JID != "jid-new@s.whatsapp.net" || sessions[0].TenantID != "tenant-new" {
		t.Fatalf("expected the second Save to overwrite jid/tenant, got %+v", sessions[0])
	}
}

func TestRegistryStoreDeleteRemovesRowSoItIsNotResumed(t *testing.T) {
	dsn := startPostgresForGateway(t)
	ctx := context.Background()

	store, err := registry.Open(ctx, dsn)
	if err != nil {
		t.Fatalf("registry.Open failed: %v", err)
	}
	t.Cleanup(store.Close)

	if err := store.Save(ctx, "channel-logged-out", "jid@s.whatsapp.net", "tenant-1"); err != nil {
		t.Fatalf("Save failed: %v", err)
	}

	sessions, err := store.ForShards(ctx, []int{0}, func(string) int { return 0 })
	if err != nil {
		t.Fatalf("ForShards (before delete) failed: %v", err)
	}
	if len(sessions) != 1 {
		t.Fatalf("expected the saved row to be present before Delete, got %+v", sessions)
	}

	if err := store.Delete(ctx, "channel-logged-out"); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}

	sessions, err = store.ForShards(ctx, []int{0}, func(string) int { return 0 })
	if err != nil {
		t.Fatalf("ForShards (after delete) failed: %v", err)
	}
	if len(sessions) != 0 {
		t.Fatalf("expected Delete to remove the row so it is never resumed, got %+v", sessions)
	}
}

func TestRegistryStoreDeleteOfUnknownChannelIsNoop(t *testing.T) {
	dsn := startPostgresForGateway(t)
	ctx := context.Background()

	store, err := registry.Open(ctx, dsn)
	if err != nil {
		t.Fatalf("registry.Open failed: %v", err)
	}
	t.Cleanup(store.Close)

	if err := store.Delete(ctx, "channel-never-saved"); err != nil {
		t.Fatalf("expected Delete of an unknown channel to be a no-op, got error: %v", err)
	}
}

func TestRegistryStoreForShardsExcludesUnownedShards(t *testing.T) {
	dsn := startPostgresForGateway(t)
	ctx := context.Background()

	store, err := registry.Open(ctx, dsn)
	if err != nil {
		t.Fatalf("registry.Open failed: %v", err)
	}
	t.Cleanup(store.Close)

	if err := store.Save(ctx, "channel-not-owned", "jid@s.whatsapp.net", "tenant-1"); err != nil {
		t.Fatalf("Save failed: %v", err)
	}

	sessions, err := store.ForShards(ctx, []int{7}, func(string) int { return 3 })
	if err != nil {
		t.Fatalf("ForShards failed: %v", err)
	}
	if len(sessions) != 0 {
		t.Fatalf("expected no sessions for an unowned shard, got %+v", sessions)
	}
}

func TestRegistryStoreGetReturnsTheDefaultSettingsForAFreshSession(t *testing.T) {
	dsn := startPostgresForGateway(t)
	ctx := context.Background()

	store, err := registry.Open(ctx, dsn)
	if err != nil {
		t.Fatalf("registry.Open failed: %v", err)
	}
	t.Cleanup(store.Close)

	if err := store.Save(ctx, "channel-defaults", "jid@s.whatsapp.net", "tenant-1"); err != nil {
		t.Fatalf("Save failed: %v", err)
	}

	got, found, err := store.Get(ctx, "channel-defaults")
	if err != nil || !found {
		t.Fatalf("Get = found %v, err %v", found, err)
	}
	if got.Settings != channelsettings.Defaults() {
		t.Fatalf("a fresh session must carry the defaults, got %+v", got.Settings)
	}
}

func TestRegistryStoreSaveSettingsRoundTripsThroughGetAndForShards(t *testing.T) {
	dsn := startPostgresForGateway(t)
	ctx := context.Background()

	store, err := registry.Open(ctx, dsn)
	if err != nil {
		t.Fatalf("registry.Open failed: %v", err)
	}
	t.Cleanup(store.Close)

	if err := store.Save(ctx, "channel-1", "jid@s.whatsapp.net", "tenant-1"); err != nil {
		t.Fatalf("Save failed: %v", err)
	}
	want := channelsettings.Settings{ListenGroups: false, ReceiveCalls: false, RejectCalls: true, CallRejectMessage: "Não atendemos ligações.", Version: 6}
	if _, err := store.SaveSettings(ctx, "channel-1", "tenant-1", want); err != nil {
		t.Fatalf("SaveSettings failed: %v", err)
	}

	got, _, err := store.Get(ctx, "channel-1")
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if got.Settings != want {
		t.Fatalf("Get settings = %+v, want %+v", got.Settings, want)
	}

	sessions, err := store.ForShards(ctx, []int{0}, func(string) int { return 0 })
	if err != nil {
		t.Fatalf("ForShards failed: %v", err)
	}
	if len(sessions) != 1 || sessions[0].Settings != want {
		t.Fatalf("ForShards settings = %+v, want %+v", sessions, want)
	}
}

func TestRegistryStoreSaveSettingsWithAnEmptyMessageClearsIt(t *testing.T) {
	dsn := startPostgresForGateway(t)
	ctx := context.Background()

	store, err := registry.Open(ctx, dsn)
	if err != nil {
		t.Fatalf("registry.Open failed: %v", err)
	}
	t.Cleanup(store.Close)

	if err := store.Save(ctx, "channel-1", "jid@s.whatsapp.net", "tenant-1"); err != nil {
		t.Fatalf("Save failed: %v", err)
	}
	withMessage := channelsettings.Settings{ListenGroups: true, ReceiveCalls: false, CallRejectMessage: "texto"}
	if _, err := store.SaveSettings(ctx, "channel-1", "tenant-1", withMessage); err != nil {
		t.Fatalf("SaveSettings(with message) failed: %v", err)
	}
	cleared := channelsettings.Settings{ListenGroups: true, ReceiveCalls: false}
	if _, err := store.SaveSettings(ctx, "channel-1", "tenant-1", cleared); err != nil {
		t.Fatalf("SaveSettings(cleared) failed: %v", err)
	}

	got, _, err := store.Get(ctx, "channel-1")
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if got.Settings != cleared {
		t.Fatalf("settings = %+v, want the message cleared %+v", got.Settings, cleared)
	}
}

func TestRegistryStoreSaveSettingsIgnoresAnotherTenantAndAnUnknownChannel(t *testing.T) {
	dsn := startPostgresForGateway(t)
	ctx := context.Background()

	store, err := registry.Open(ctx, dsn)
	if err != nil {
		t.Fatalf("registry.Open failed: %v", err)
	}
	t.Cleanup(store.Close)

	if err := store.Save(ctx, "channel-1", "jid@s.whatsapp.net", "tenant-1"); err != nil {
		t.Fatalf("Save failed: %v", err)
	}
	muted := channelsettings.Settings{ListenGroups: false, ReceiveCalls: false}

	if _, err := store.SaveSettings(ctx, "channel-1", "tenant-other", muted); err != nil {
		t.Fatalf("SaveSettings with another tenant failed: %v", err)
	}
	got, _, err := store.Get(ctx, "channel-1")
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if got.Settings != channelsettings.Defaults() {
		t.Fatalf("another tenant must not change the settings, got %+v", got.Settings)
	}

	if _, err := store.SaveSettings(ctx, "channel-unknown", "tenant-1", muted); err != nil {
		t.Fatalf("SaveSettings for an unknown channel failed: %v", err)
	}
	if _, found, err := store.Get(ctx, "channel-unknown"); err != nil || found {
		t.Fatalf("SaveSettings must not create a session, found %v err %v", found, err)
	}
}

func TestRegistryOpenAddsTheSettingsColumnsToAnExistingTableKeepingTheDefaults(t *testing.T) {
	dsn := startPostgresForGateway(t)
	ctx := context.Background()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New failed: %v", err)
	}
	t.Cleanup(pool.Close)

	if _, err := pool.Exec(ctx, `CREATE TABLE gateway_channel_sessions (
		channel_id text PRIMARY KEY,
		jid text NOT NULL,
		tenant_id text NOT NULL,
		paired_at timestamptz NOT NULL DEFAULT now()
	)`); err != nil {
		t.Fatalf("create legacy table failed: %v", err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO gateway_channel_sessions (channel_id, jid, tenant_id) VALUES ('legacy', 'jid@s.whatsapp.net', 'tenant-1')`); err != nil {
		t.Fatalf("insert legacy row failed: %v", err)
	}

	store, err := registry.Open(ctx, dsn)
	if err != nil {
		t.Fatalf("registry.Open on the legacy table failed: %v", err)
	}
	t.Cleanup(store.Close)

	got, found, err := store.Get(ctx, "legacy")
	if err != nil || !found {
		t.Fatalf("Get legacy = found %v, err %v", found, err)
	}
	if got.Settings != channelsettings.Defaults() {
		t.Fatalf("an existing row must take the defaults, got %+v", got.Settings)
	}
}

func TestRegistryStoreSaveSettingsWithAStaleVersionDoesNotOverwriteAHigherOne(t *testing.T) {
	dsn := startPostgresForGateway(t)
	ctx := context.Background()

	store, err := registry.Open(ctx, dsn)
	if err != nil {
		t.Fatalf("registry.Open failed: %v", err)
	}
	t.Cleanup(store.Close)

	if err := store.Save(ctx, "channel-1", "jid@s.whatsapp.net", "tenant-1"); err != nil {
		t.Fatalf("Save failed: %v", err)
	}
	current := channelsettings.Settings{ListenGroups: false, ReceiveCalls: false, CallRejectMessage: "Atual.", Version: 5}
	if result, err := store.SaveSettings(ctx, "channel-1", "tenant-1", current); err != nil || result != registry.SettingsSaved {
		t.Fatalf("SaveSettings(current) = %v, %v, want saved", result, err)
	}

	stale := channelsettings.Settings{ListenGroups: true, ReceiveCalls: true, Version: 4}
	if result, err := store.SaveSettings(ctx, "channel-1", "tenant-1", stale); err != nil || result != registry.SettingsStale {
		t.Fatalf("SaveSettings(stale) = %v, %v, want stale", result, err)
	}
	got, _, err := store.Get(ctx, "channel-1")
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if got.Settings != current {
		t.Fatalf("a stale version must not overwrite, got %+v want %+v", got.Settings, current)
	}

	equal := channelsettings.Settings{ListenGroups: true, ReceiveCalls: true, Version: 5}
	if result, err := store.SaveSettings(ctx, "channel-1", "tenant-1", equal); err != nil || result != registry.SettingsSaved {
		t.Fatalf("SaveSettings(equal) = %v, %v, want saved", result, err)
	}

	if result, err := store.SaveSettings(ctx, "channel-unknown", "tenant-1", equal); err != nil || result != registry.SettingsNoSession {
		t.Fatalf("SaveSettings(unknown) = %v, %v, want no session", result, err)
	}
}

func openRegistry(t *testing.T) *registry.Store {
	t.Helper()
	store, err := registry.Open(context.Background(), startPostgresForGateway(t))
	if err != nil {
		t.Fatalf("registry.Open failed: %v", err)
	}
	t.Cleanup(store.Close)
	return store
}

func TestRegistryHistoryImportKeepsCountingAfterItIsFinished(t *testing.T) {
	store := openRegistry(t)
	ctx := context.Background()

	if _, found, err := store.ActiveHistoryImport(ctx, "channel-history"); err != nil || found {
		t.Fatalf("a channel starts without an import, found %v err %v", found, err)
	}
	if err := store.BeginHistoryImport(ctx, "channel-history", "tenant-1", "import-1"); err != nil {
		t.Fatalf("BeginHistoryImport failed: %v", err)
	}
	for want := 1; want <= 2; want++ {
		total, err := store.CountHistoryBatch(ctx, "channel-history", "import-1")
		if err != nil || total != want {
			t.Fatalf("CountHistoryBatch = %d, %v; want %d", total, err, want)
		}
	}
	active, found, err := store.ActiveHistoryImport(ctx, "channel-history")
	if err != nil || !found || active != (registry.HistoryImport{TenantID: "tenant-1", ImportID: "import-1", Batches: 2}) {
		t.Fatalf("ActiveHistoryImport = %+v, %v, %v", active, found, err)
	}
	if err := store.FinishHistoryImport(ctx, "channel-history", "import-1"); err != nil {
		t.Fatalf("FinishHistoryImport failed: %v", err)
	}
	active, found, err = store.ActiveHistoryImport(ctx, "channel-history")
	if err != nil || !found || active != (registry.HistoryImport{TenantID: "tenant-1", ImportID: "import-1", Batches: 2, Finished: true}) {
		t.Fatalf("a finished import stays in the registry marked finished, got %+v, %v, %v", active, found, err)
	}
	if total, err := store.CountHistoryBatch(ctx, "channel-history", "import-1"); err != nil || total != 3 {
		t.Fatalf("a batch published after the end still counts, got %d, %v", total, err)
	}
}

func TestRegistrySkippedHistoryChatsCountEachChatOnce(t *testing.T) {
	store := openRegistry(t)
	ctx := context.Background()

	if err := store.BeginHistoryImport(ctx, "channel-history", "tenant-1", "import-1"); err != nil {
		t.Fatalf("BeginHistoryImport failed: %v", err)
	}
	if total, err := store.SkipHistoryChats(ctx, "channel-history", "import-1", []string{"111@lid", "222@lid"}); err != nil || total != 2 {
		t.Fatalf("SkipHistoryChats = %d, %v; want 2", total, err)
	}
	if total, err := store.SkipHistoryChats(ctx, "channel-history", "import-1", []string{"222@lid", "333@lid"}); err != nil || total != 3 {
		t.Fatalf("a chat skipped again in another chunk counts once, got %d, %v; want 3", total, err)
	}
	if active, _, err := store.ActiveHistoryImport(ctx, "channel-history"); err != nil || active.SkippedChats != 3 {
		t.Fatalf("ActiveHistoryImport must carry the skipped chats, got %+v, %v", active, err)
	}
	if _, err := store.SkipHistoryChats(ctx, "channel-history", "import-old", []string{"444@lid"}); !errors.Is(err, registry.ErrNoHistoryImport) {
		t.Fatalf("skipping chats of another import must report ErrNoHistoryImport, got %v", err)
	}
}

func TestRegistryFinishedHistoryImportGoesQuietAfterThePeriodWithoutBatches(t *testing.T) {
	dsn := startPostgresForGateway(t)
	ctx := context.Background()
	store, err := registry.Open(ctx, dsn)
	if err != nil {
		t.Fatalf("registry.Open failed: %v", err)
	}
	t.Cleanup(store.Close)
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New failed: %v", err)
	}
	t.Cleanup(pool.Close)

	for _, channelID := range []string{"channel-finished", "channel-running"} {
		if err := store.Save(ctx, channelID, channelID+"@s.whatsapp.net", "tenant-1"); err != nil {
			t.Fatalf("Save(%s) failed: %v", channelID, err)
		}
		if err := store.BeginHistoryImport(ctx, channelID, "tenant-1", "import-"+channelID); err != nil {
			t.Fatalf("BeginHistoryImport(%s) failed: %v", channelID, err)
		}
	}
	if err := store.FinishHistoryImport(ctx, "channel-finished", "import-channel-finished"); err != nil {
		t.Fatalf("FinishHistoryImport failed: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE gateway_history_imports SET touched_at = now() - make_interval(secs => $1)`, (registry.HistoryQuietPeriod + time.Minute).Seconds()); err != nil {
		t.Fatalf("age the imports: %v", err)
	}

	if _, found, err := store.ActiveHistoryImport(ctx, "channel-finished"); err != nil || found {
		t.Fatalf("a finished import quiet for longer than the period is over, found %v err %v", found, err)
	}
	if _, err := store.CountHistoryBatch(ctx, "channel-finished", "import-channel-finished"); !errors.Is(err, registry.ErrNoHistoryImport) {
		t.Fatalf("a quiet finished import takes no more batches, got %v", err)
	}
	if session, _, err := store.Get(ctx, "channel-finished"); err != nil || session.ImportingHistory {
		t.Fatalf("a channel whose finished import went quiet is no longer importing, got %+v err %v", session, err)
	}
	if active, found, err := store.ActiveHistoryImport(ctx, "channel-running"); err != nil || !found || active.Finished {
		t.Fatalf("an import that has not ended never goes quiet, got %+v found %v err %v", active, found, err)
	}
}

func TestRegistryClearHistoryImportRemovesTheImportOfTheChannel(t *testing.T) {
	store := openRegistry(t)
	ctx := context.Background()

	if err := store.BeginHistoryImport(ctx, "channel-history", "tenant-1", "import-1"); err != nil {
		t.Fatalf("BeginHistoryImport failed: %v", err)
	}
	if err := store.FinishHistoryImport(ctx, "channel-history", "import-1"); err != nil {
		t.Fatalf("FinishHistoryImport failed: %v", err)
	}
	if err := store.ClearHistoryImport(ctx, "channel-history"); err != nil {
		t.Fatalf("ClearHistoryImport failed: %v", err)
	}
	if _, found, err := store.ActiveHistoryImport(ctx, "channel-history"); err != nil || found {
		t.Fatalf("a cleared import is gone, found %v err %v", found, err)
	}
	if err := store.ClearHistoryImport(ctx, "channel-without-import"); err != nil {
		t.Fatalf("clearing a channel without an import is a no-op, got %v", err)
	}
}

func TestRegistryOpenAddsTheHistoryColumnsToAnExistingImportsTable(t *testing.T) {
	dsn := startPostgresForGateway(t)
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New failed: %v", err)
	}
	t.Cleanup(pool.Close)

	if _, err := pool.Exec(ctx, `CREATE TABLE gateway_history_imports (
		channel_id text PRIMARY KEY,
		tenant_id text NOT NULL,
		import_id text NOT NULL,
		batches integer NOT NULL DEFAULT 0,
		started_at timestamptz NOT NULL DEFAULT now()
	)`); err != nil {
		t.Fatalf("create the previous imports table failed: %v", err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO gateway_history_imports (channel_id, tenant_id, import_id, batches) VALUES ('channel-previous', 'tenant-1', 'import-1', 4)`); err != nil {
		t.Fatalf("insert the previous row failed: %v", err)
	}

	store, err := registry.Open(ctx, dsn)
	if err != nil {
		t.Fatalf("registry.Open on the previous imports table failed: %v", err)
	}
	t.Cleanup(store.Close)

	active, found, err := store.ActiveHistoryImport(ctx, "channel-previous")
	if err != nil || !found || active != (registry.HistoryImport{TenantID: "tenant-1", ImportID: "import-1", Batches: 4}) {
		t.Fatalf("an import in flight before the upgrade keeps running, got %+v found %v err %v", active, found, err)
	}
}

func TestRegistryBeginHistoryImportReplacesThePreviousOneAndResetsTheCount(t *testing.T) {
	store := openRegistry(t)
	ctx := context.Background()

	if err := store.BeginHistoryImport(ctx, "channel-history", "tenant-1", "import-old"); err != nil {
		t.Fatalf("BeginHistoryImport(old) failed: %v", err)
	}
	if _, err := store.CountHistoryBatch(ctx, "channel-history", "import-old"); err != nil {
		t.Fatalf("CountHistoryBatch failed: %v", err)
	}
	if _, err := store.SkipHistoryChats(ctx, "channel-history", "import-old", []string{"111@lid"}); err != nil {
		t.Fatalf("SkipHistoryChats failed: %v", err)
	}
	if err := store.FinishHistoryImport(ctx, "channel-history", "import-old"); err != nil {
		t.Fatalf("FinishHistoryImport(old) failed: %v", err)
	}
	if err := store.BeginHistoryImport(ctx, "channel-history", "tenant-1", "import-new"); err != nil {
		t.Fatalf("BeginHistoryImport(new) failed: %v", err)
	}

	active, _, err := store.ActiveHistoryImport(ctx, "channel-history")
	if err != nil || active != (registry.HistoryImport{TenantID: "tenant-1", ImportID: "import-new"}) {
		t.Fatalf("a new pairing replaces the import and resets the count, got %+v err %v", active, err)
	}
	if _, err := store.CountHistoryBatch(ctx, "channel-history", "import-old"); !errors.Is(err, registry.ErrNoHistoryImport) {
		t.Fatalf("a batch of the replaced import must report ErrNoHistoryImport, got %v", err)
	}
	if err := store.FinishHistoryImport(ctx, "channel-history", "import-old"); err != nil {
		t.Fatalf("FinishHistoryImport(old) failed: %v", err)
	}
	if active, found, _ := store.ActiveHistoryImport(ctx, "channel-history"); !found || active.ImportID != "import-new" || active.Finished {
		t.Fatalf("finishing the replaced import must keep the new one, got %+v found %v", active, found)
	}
}

func TestRegistrySessionsTellWhichChannelIsImportingHistory(t *testing.T) {
	store := openRegistry(t)
	ctx := context.Background()

	for _, channelID := range []string{"channel-importing", "channel-idle"} {
		if err := store.Save(ctx, channelID, channelID+"@s.whatsapp.net", "tenant-1"); err != nil {
			t.Fatalf("Save(%s) failed: %v", channelID, err)
		}
	}
	if err := store.BeginHistoryImport(ctx, "channel-importing", "tenant-1", "import-1"); err != nil {
		t.Fatalf("BeginHistoryImport failed: %v", err)
	}

	importing, _, err := store.Get(ctx, "channel-importing")
	if err != nil || !importing.ImportingHistory {
		t.Fatalf("Get must report the active import, got %+v err %v", importing, err)
	}
	idle, _, err := store.Get(ctx, "channel-idle")
	if err != nil || idle.ImportingHistory {
		t.Fatalf("Get must report no import for an idle channel, got %+v err %v", idle, err)
	}
	sessions, err := store.ForShards(ctx, []int{0}, func(string) int { return 0 })
	if err != nil || len(sessions) != 2 {
		t.Fatalf("ForShards = %+v, %v", sessions, err)
	}
	for _, cs := range sessions {
		if cs.ImportingHistory != (cs.ChannelID == "channel-importing") {
			t.Fatalf("ForShards reports the import wrong for %+v", cs)
		}
	}
}

func TestRegistryDeleteAlsoEndsTheHistoryImport(t *testing.T) {
	store := openRegistry(t)
	ctx := context.Background()

	if err := store.Save(ctx, "channel-history", "jid@s.whatsapp.net", "tenant-1"); err != nil {
		t.Fatalf("Save failed: %v", err)
	}
	if err := store.BeginHistoryImport(ctx, "channel-history", "tenant-1", "import-1"); err != nil {
		t.Fatalf("BeginHistoryImport failed: %v", err)
	}
	if err := store.Delete(ctx, "channel-history"); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	if _, found, err := store.ActiveHistoryImport(ctx, "channel-history"); err != nil || found {
		t.Fatalf("logging out ends the import, found %v err %v", found, err)
	}
}
