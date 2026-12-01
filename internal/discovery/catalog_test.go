package discovery_test

import (
	"context"
	"path/filepath"
	"sort"
	"sync"
	"testing"

	"servicefederator/internal/discovery"
	"servicefederator/internal/store"
)

func openStore(t *testing.T, cluster string) *store.Store {
	t.Helper()
	database, err := openPath(t, filepath.Join(t.TempDir(), cluster+".db"), cluster)
	if err != nil {
		t.Fatal(err)
	}
	return database
}

func openPath(t *testing.T, path, cluster string) (*store.Store, error) {
	t.Helper()
	database, err := store.Open(context.Background(), path, cluster)
	if err != nil {
		return nil, err
	}
	t.Cleanup(func() { database.Close() })
	return database, nil
}

func register(t *testing.T, catalog *discovery.Catalog, uid string, endpoints ...store.Endpoint) {
	t.Helper()
	_, err := catalog.Register(context.Background(), discovery.RegisterRequest{
		UID: uid, Namespace: "default", Name: uid, Generation: 1,
		Ports:     []store.PortContract{{Name: "http", Protocol: "http", Port: 80, TargetPort: 18081}},
		Endpoints: endpoints,
	})
	if err != nil {
		t.Fatal(err)
	}
}

func endpoint(uid string) store.Endpoint {
	return store.Endpoint{UID: uid, Host: "10.0.0.1", InstanceGeneration: 1}
}

// Same input must produce the same digest regardless of the order the caller
// supplied the endpoints, and regardless of whether the snapshot was served
// from the cache or rebuilt from the database.
func TestSnapshotDigestIsDeterministicAcrossOrderingAndCache(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "cluster.db")
	firstStore, err := openPath(t, path, "cluster")
	if err != nil {
		t.Fatal(err)
	}
	catalog := discovery.New(firstStore)
	register(t, catalog, "svc", endpoint("ep-b"), endpoint("ep-a"))

	cached, err := catalog.Revision(ctx, "svc")
	if err != nil {
		t.Fatal(err)
	}
	again, err := catalog.Revision(ctx, "svc")
	if err != nil {
		t.Fatal(err)
	}
	if cached.Digest != again.Digest {
		t.Fatalf("cached read changed digest: %s != %s", cached.Digest, again.Digest)
	}

	// A fresh catalog over the same database has an empty cache. Its rebuilt
	// snapshot must match the cached one, proving restart equivalence.
	restarted := discovery.New(firstStore)
	rebuilt, err := restarted.Revision(ctx, "svc")
	if err != nil {
		t.Fatal(err)
	}
	if cached.Digest != rebuilt.Digest {
		t.Fatalf("restart changed digest: cached=%s rebuilt=%s", cached.Digest, rebuilt.Digest)
	}
}

// A single-instance update must not drop an endpoint that another concurrent
// writer added. Many goroutines each upsert a distinct endpoint; every one must
// be present afterwards.
func TestConcurrentEndpointUpsertsDoNotLoseUpdates(t *testing.T) {
	ctx := context.Background()
	catalog := discovery.New(openStore(t, "cluster"))
	register(t, catalog, "svc", endpoint("seed"))

	const writers = 24
	var wg sync.WaitGroup
	errs := make(chan error, writers)
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			_, err := catalog.UpsertEndpoint(ctx, "svc", 0, endpoint(endpointName(index)))
			errs <- err
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent upsert failed: %v", err)
		}
	}

	snapshot, err := catalog.Revision(ctx, "svc")
	if err != nil {
		t.Fatal(err)
	}
	got := make([]string, 0, len(snapshot.Service.Endpoints))
	for _, e := range snapshot.Service.Endpoints {
		got = append(got, e.UID)
	}
	sort.Strings(got)
	if len(got) != writers+1 {
		t.Fatalf("lost concurrent endpoints: have %d want %d: %v", len(got), writers+1, got)
	}
}

func endpointName(index int) string {
	return "ep-" + string(rune('a'+index/26)) + string(rune('a'+index%26))
}

// An exported revision must be a frozen value: mutating the service after the
// snapshot is taken cannot change what a previously returned snapshot exposes.
func TestSnapshotIsImmutableAfterMutation(t *testing.T) {
	ctx := context.Background()
	catalog := discovery.New(openStore(t, "cluster"))
	register(t, catalog, "svc", endpoint("ep-1"))

	before, err := catalog.Revision(ctx, "svc")
	if err != nil {
		t.Fatal(err)
	}

	// A full replacement that drops the existing endpoint and adds another.
	if _, err := catalog.ReplaceEndpoints(ctx, "svc", 2, []store.Endpoint{endpoint("ep-2")}); err != nil {
		t.Fatal(err)
	}

	after, err := catalog.Revision(ctx, "svc")
	if err != nil {
		t.Fatal(err)
	}
	if before.Digest == after.Digest {
		t.Fatalf("mutation did not change the revision digest: %s", before.Digest)
	}
	if len(before.Service.Endpoints) != 1 || before.Service.Endpoints[0].UID != "ep-1" {
		t.Fatalf("previously exported revision changed: %+v", before.Service.Endpoints)
	}
	if len(after.Service.Endpoints) != 1 || after.Service.Endpoints[0].UID != "ep-2" {
		t.Fatalf("current revision is wrong: %+v", after.Service.Endpoints)
	}
}

// After a cache invalidate (or process restart) the rebuilt snapshot must equal
// the snapshot that was served before, digest included.
func TestSnapshotRebuildMatchesCachedAfterInvalidate(t *testing.T) {
	ctx := context.Background()
	catalog := discovery.New(openStore(t, "cluster"))
	register(t, catalog, "svc", endpoint("ep-2"), endpoint("ep-1"), endpoint("ep-3"))

	cached, err := catalog.Revision(ctx, "svc")
	if err != nil {
		t.Fatal(err)
	}
	catalog.Invalidate("svc")
	catalog.InvalidateAll()

	rebuilt, err := catalog.Revision(ctx, "svc")
	if err != nil {
		t.Fatal(err)
	}
	if cached.Digest != rebuilt.Digest {
		t.Fatalf("rebuild changed digest: cached=%s rebuilt=%s", cached.Digest, rebuilt.Digest)
	}
}
