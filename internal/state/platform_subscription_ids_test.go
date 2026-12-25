package state

import "testing"

func TestPlatformSubscriptionIDsUpgradeFromV11(t *testing.T) {
	repo := newTestStateRepo(t)
	down, err := migrationsFS.ReadFile("migrations/state/000012_platform_subscription_ids.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.db.Exec(string(down)); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.db.Exec(`UPDATE schema_migrations SET version = 11;
		INSERT INTO platforms(id, name, sticky_ttl_ns, updated_at_ns) VALUES ('old', 'team', 1, 1);`); err != nil {
		t.Fatal(err)
	}
	if err := MigrateStateDB(repo.db); err != nil {
		t.Fatal(err)
	}
	prev, err := repo.GetPlatform("old")
	if err != nil || prev == nil || len(prev.SubscriptionIDs) != 0 || prev.Name != "team" {
		t.Fatalf("unexpected old platform after migration: %+v, err=%v", prev, err)
	}
	const id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	prev.SubscriptionIDs = []string{" AAAAAAAA-AAAA-4AAA-8AAA-AAAAAAAAAAAA "}
	if err := repo.UpsertPlatform(*prev); err != nil {
		t.Fatal(err)
	}
	platforms, err := repo.ListPlatforms()
	if err != nil || len(platforms) != 1 || len(platforms[0].SubscriptionIDs) != 1 || platforms[0].SubscriptionIDs[0] != id {
		t.Fatalf("restored subscriptions: %+v, err=%v", platforms, err)
	}
	prev.SubscriptionIDs = []string{""}
	if err := repo.UpsertPlatform(*prev); err == nil {
		t.Fatal("blank subscription must not turn into unrestricted routing")
	}
}
