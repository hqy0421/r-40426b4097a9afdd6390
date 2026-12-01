package discovery

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"servicefederator/internal/store"
)

// Catalog owns the local service view. It keeps an in-memory snapshot cache so
// that repeated reads of an unchanged service do not re-read, re-copy and
// re-sort the complete endpoint set. Every mutation advances the store's
// service revision; the cache is keyed by that revision plus the update
// timestamp, so an external writer or a process restart simply produces a
// cache miss that rebuilds the identical snapshot from the database.
type Catalog struct {
	store *store.Store
	mu    sync.RWMutex
	cache map[string]cacheEntry
}

type cacheEntry struct {
	snapshot Snapshot
}

// Snapshot is an immutable revision of one local service. The slices it holds
// are private copies owned by the snapshot: handing a Snapshot to a reader (the
// exporter, for example) can never observe a later mutation, and a caller that
// mutates the returned value cannot corrupt the cache.
type Snapshot struct {
	Service   store.Service `json:"service"`
	Digest    string        `json:"digest"`
	Revision  int64         `json:"revision"`
	Generated time.Time     `json:"generated_at"`
}

func New(database *store.Store) *Catalog {
	return &Catalog{store: database, cache: make(map[string]cacheEntry)}
}

type RegisterRequest struct {
	UID        string               `json:"uid"`
	Namespace  string               `json:"namespace"`
	Name       string               `json:"name"`
	Generation int64                `json:"generation"`
	Ports      []store.PortContract `json:"ports"`
	Endpoints  []store.Endpoint     `json:"endpoints"`
}

func (c *Catalog) Register(ctx context.Context, request RegisterRequest) (store.Service, error) {
	service := store.Service{
		UID: request.UID, ClusterID: c.store.ClusterID(), Namespace: request.Namespace, Name: request.Name,
		Generation: request.Generation, Ports: request.Ports, Endpoints: request.Endpoints,
	}
	if service.Generation == 0 {
		service.Generation = 1
	}
	for i := range service.Endpoints {
		if service.Endpoints[i].ServiceUID == "" {
			service.Endpoints[i].ServiceUID = service.UID
		}
		if service.Endpoints[i].InstanceGeneration == 0 {
			service.Endpoints[i].InstanceGeneration = service.Generation
		}
	}
	value, err := c.store.PutService(ctx, service)
	if err != nil {
		return store.Service{}, err
	}
	c.installFromService(value)
	return value, nil
}

// ReplaceEndpoints replaces the complete endpoint set atomically. The store
// reads the current generation inside the same transaction as the write, so a
// concurrent endpoint delta that commits first is not silently overwritten by a
// stale read-modify-write performed in the catalog.
func (c *Catalog) ReplaceEndpoints(ctx context.Context, serviceUID string, generation int64, endpoints []store.Endpoint) (store.Service, error) {
	value, err := c.store.ReplaceServiceEndpoints(ctx, serviceUID, generation, endpoints)
	if err != nil {
		return store.Service{}, err
	}
	c.installFromService(value)
	return value, nil
}

// UpsertEndpoint adds or updates one endpoint instance without touching the
// service's other endpoints. Concurrent updates to different endpoint UIDs all
// survive because each runs in its own store transaction and only writes the
// rows it names.
func (c *Catalog) UpsertEndpoint(ctx context.Context, serviceUID string, generation int64, endpoint store.Endpoint) (store.Service, error) {
	return c.ApplyEndpointDelta(ctx, serviceUID, store.EndpointDelta{Generation: generation, Upserts: []store.Endpoint{endpoint}})
}

// RemoveEndpoint deletes one endpoint instance, preserving every other
// endpoint of the service.
func (c *Catalog) RemoveEndpoint(ctx context.Context, serviceUID string, generation int64, endpointUID string) (store.Service, error) {
	return c.ApplyEndpointDelta(ctx, serviceUID, store.EndpointDelta{Generation: generation, Deletes: []string{endpointUID}})
}

// ApplyEndpointDelta applies a partial endpoint change and refreshes the
// snapshot cache from the committed result.
func (c *Catalog) ApplyEndpointDelta(ctx context.Context, serviceUID string, delta store.EndpointDelta) (store.Service, error) {
	value, err := c.store.ApplyEndpointDelta(ctx, serviceUID, delta)
	if err != nil {
		return store.Service{}, err
	}
	c.installFromService(value)
	return value, nil
}

func (c *Catalog) Get(ctx context.Context, uid string) (store.Service, error) {
	return c.store.Service(ctx, uid)
}
func (c *Catalog) List(ctx context.Context) ([]store.Service, error) {
	return c.store.ListServices(ctx)
}

// Revision returns an immutable snapshot of the service. Unchanged reads are
// served from the cache without touching the endpoint table; a changed
// revision rebuilds the canonical snapshot from one consistent database read.
func (c *Catalog) Revision(ctx context.Context, uid string) (Snapshot, error) {
	revision, updatedAt, err := c.store.ServiceVersion(ctx, uid)
	if err != nil {
		return Snapshot{}, err
	}
	c.mu.RLock()
	entry, ok := c.cache[uid]
	c.mu.RUnlock()
	if ok && entry.snapshot.Revision == revision && entry.snapshot.Service.UpdatedAt.Equal(updatedAt) {
		return entry.snapshot, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if entry, ok := c.cache[uid]; ok && entry.snapshot.Revision == revision && entry.snapshot.Service.UpdatedAt.Equal(updatedAt) {
		return entry.snapshot, nil
	}
	service, err := c.store.Service(ctx, uid)
	if err != nil {
		return Snapshot{}, err
	}
	snapshot, err := buildSnapshot(service)
	if err != nil {
		return Snapshot{}, err
	}
	c.installLocked(uid, snapshot)
	return snapshot, nil
}

// Snapshot preserves the original discovery API. The returned service is the
// immutable revision's copy; the digest is the deterministic snapshot digest.
func (c *Catalog) Snapshot(ctx context.Context, uid string) (store.Service, string, error) {
	revision, err := c.Revision(ctx, uid)
	if err != nil {
		return store.Service{}, "", err
	}
	return revision.Service, revision.Digest, nil
}

// Invalidate drops the cached snapshot for a service. It is used when a caller
// mutates the store directly rather than through the catalog.
func (c *Catalog) Invalidate(uid string) {
	c.mu.Lock()
	delete(c.cache, uid)
	c.mu.Unlock()
}

// InvalidateAll drops every cached snapshot. A later read rebuilds from the
// database and must produce the same digest as the pre-restart snapshot.
func (c *Catalog) InvalidateAll() {
	c.mu.Lock()
	c.cache = make(map[string]cacheEntry)
	c.mu.Unlock()
}

func (c *Catalog) installFromService(service store.Service) {
	snapshot, err := buildSnapshot(service)
	if err != nil {
		// A failed digest can only come from an unencodable value, which the
		// store validation already rejects. Invalidate so the next read
		// rebuilds rather than serving a stale snapshot.
		c.Invalidate(service.UID)
		return
	}
	c.mu.Lock()
	c.installLocked(service.UID, snapshot)
	c.mu.Unlock()
}

// installLocked stores a snapshot unless an already-cached snapshot is newer.
// Mutations committed by separate store transactions may reach the cache out of
// order; comparing the update timestamp (and then revision) keeps the cache on
// the newest committed view without losing the older transaction's rows, which
// are already contained in the newer full service.
func (c *Catalog) installLocked(uid string, snapshot Snapshot) {
	if existing, ok := c.cache[uid]; ok {
		if snapshot.Service.UpdatedAt.Before(existing.snapshot.Service.UpdatedAt) {
			return
		}
		if snapshot.Service.UpdatedAt.Equal(existing.snapshot.Service.UpdatedAt) &&
			snapshot.Service.Revision < existing.snapshot.Service.Revision {
			return
		}
	}
	c.cache[uid] = cacheEntry{snapshot: snapshot}
}

// buildSnapshot canonicalizes a service into an immutable snapshot. Ports are
// sorted by name (unique, enforced by validation) and endpoints by UID, which
// is exactly the canonical order used by ExportRecord.CalculateDigest. The
// digest therefore depends only on the service content, not on map iteration,
// request ordering or a previous cache state, so a cache miss or restart
// reproduces the identical digest.
func buildSnapshot(service store.Service) (Snapshot, error) {
	service.Ports = store.CanonicalPorts(service.Ports)
	service.Endpoints = canonicalEndpoints(service.Endpoints)
	record := store.ExportRecord{ID: "snapshot", SourceCluster: service.ClusterID, ServiceUID: service.UID,
		Namespace: service.Namespace, Name: service.Name, Epoch: 1, Generation: service.Generation,
		Ports: service.Ports, Endpoints: service.Endpoints}
	digest, err := record.CanonicalDigest()
	if err != nil {
		return Snapshot{}, fmt.Errorf("digest discovery snapshot: %w", err)
	}
	return Snapshot{Service: service, Digest: digest, Revision: service.Revision, Generated: time.Now().UTC()}, nil
}

// canonicalEndpoints returns a private, UID-sorted copy. It avoids allocating
// when the input is already sorted and uniquely owned.
func canonicalEndpoints(endpoints []store.Endpoint) []store.Endpoint {
	if sort.SliceIsSorted(endpoints, func(i, j int) bool { return endpoints[i].UID < endpoints[j].UID }) {
		return endpoints
	}
	out := append([]store.Endpoint(nil), endpoints...)
	sort.Slice(out, func(i, j int) bool { return out[i].UID < out[j].UID })
	return out
}
