package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"time"
)

func (s *Store) PutPeer(ctx context.Context, peer Cluster) (Cluster, error) {
	if err := s.ensureOpen(); err != nil {
		return Cluster{}, err
	}
	if err := peer.Validate(); err != nil {
		return Cluster{}, err
	}
	if peer.ID == s.clusterID {
		return Cluster{}, fmt.Errorf("peer id cannot equal local cluster id")
	}
	if peer.BaseURL == "" {
		return Cluster{}, fmt.Errorf("peer base_url is required")
	}
	now := time.Now().UTC()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Cluster{}, fmt.Errorf("begin peer transaction: %w", err)
	}
	defer tx.Rollback()
	var createdText string
	err = tx.QueryRowContext(ctx, `SELECT created_at FROM peers WHERE id=?`, peer.ID).Scan(&createdText)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return Cluster{}, fmt.Errorf("read existing peer: %w", err)
	}
	if errors.Is(err, sql.ErrNoRows) {
		peer.CreatedAt = now
	} else {
		peer.CreatedAt, err = parseDBTime(createdText)
		if err != nil {
			return Cluster{}, err
		}
	}
	peer.UpdatedAt = now
	if _, err := tx.ExecContext(ctx, `INSERT INTO peers(id,base_url,priority,created_at,updated_at) VALUES(?,?,?,?,?)
		ON CONFLICT(id) DO UPDATE SET base_url=excluded.base_url,priority=excluded.priority,updated_at=excluded.updated_at`,
		peer.ID, peer.BaseURL, peer.Priority, dbTime(peer.CreatedAt), dbTime(peer.UpdatedAt)); err != nil {
		return Cluster{}, fmt.Errorf("write peer: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO peer_sequences(peer_id,next_outbound,outbound_ack,inbound_ack,updated_at)
		VALUES(?,1,0,0,?) ON CONFLICT(peer_id) DO NOTHING`, peer.ID, dbTime(now)); err != nil {
		return Cluster{}, fmt.Errorf("initialize peer sequence: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return Cluster{}, fmt.Errorf("commit peer: %w", err)
	}
	return peer, nil
}

func (s *Store) Peer(ctx context.Context, id string) (Cluster, error) {
	if err := s.ensureOpen(); err != nil {
		return Cluster{}, err
	}
	var peer Cluster
	var createdText, updatedText string
	err := s.db.QueryRowContext(ctx, `SELECT id,base_url,priority,created_at,updated_at FROM peers WHERE id=?`, id).
		Scan(&peer.ID, &peer.BaseURL, &peer.Priority, &createdText, &updatedText)
	if errors.Is(err, sql.ErrNoRows) {
		return Cluster{}, ErrNotFound
	}
	if err != nil {
		return Cluster{}, fmt.Errorf("read peer: %w", err)
	}
	peer.CreatedAt, err = parseDBTime(createdText)
	if err != nil {
		return Cluster{}, err
	}
	peer.UpdatedAt, err = parseDBTime(updatedText)
	if err != nil {
		return Cluster{}, err
	}
	return peer, nil
}

func (s *Store) ListPeers(ctx context.Context) ([]Cluster, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id,base_url,priority,created_at,updated_at FROM peers ORDER BY priority,id`)
	if err != nil {
		return nil, fmt.Errorf("list peers: %w", err)
	}
	defer rows.Close()
	var peers []Cluster
	for rows.Next() {
		var peer Cluster
		var createdText, updatedText string
		if err := rows.Scan(&peer.ID, &peer.BaseURL, &peer.Priority, &createdText, &updatedText); err != nil {
			return nil, fmt.Errorf("scan peer: %w", err)
		}
		peer.CreatedAt, err = parseDBTime(createdText)
		if err != nil {
			return nil, err
		}
		peer.UpdatedAt, err = parseDBTime(updatedText)
		if err != nil {
			return nil, err
		}
		peers = append(peers, peer)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate peers: %w", err)
	}
	return peers, nil
}

func (s *Store) PutService(ctx context.Context, service Service) (Service, error) {
	if err := s.ensureOpen(); err != nil {
		return Service{}, err
	}
	if service.ClusterID == "" {
		service.ClusterID = s.clusterID
	}
	if service.ClusterID != s.clusterID {
		return Service{}, fmt.Errorf("local service cluster %q does not match %q", service.ClusterID, s.clusterID)
	}
	if service.Generation == 0 {
		service.Generation = 1
	}
	if err := service.Validate(); err != nil {
		return Service{}, err
	}
	portsJSON, err := marshalJSON(CanonicalPorts(service.Ports))
	if err != nil {
		return Service{}, fmt.Errorf("marshal ports: %w", err)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Service{}, fmt.Errorf("begin service transaction: %w", err)
	}
	defer tx.Rollback()
	// Sample after the write connection is acquired so commits that serialize
	// behind this one observe a strictly later updated_at.
	now := time.Now().UTC()
	var currentGeneration, currentRevision int64
	var createdText string
	err = tx.QueryRowContext(ctx, `SELECT generation,revision,created_at FROM services WHERE uid=?`, service.UID).
		Scan(&currentGeneration, &currentRevision, &createdText)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return Service{}, fmt.Errorf("read existing service: %w", err)
	}
	if errors.Is(err, sql.ErrNoRows) {
		service.Revision = 1
		service.CreatedAt = now
	} else {
		if service.Generation < currentGeneration {
			return Service{}, fmt.Errorf("%w: current=%d supplied=%d", ErrStaleGeneration, currentGeneration, service.Generation)
		}
		service.Revision = currentRevision + 1
		service.CreatedAt, err = parseDBTime(createdText)
		if err != nil {
			return Service{}, err
		}
	}
	service.UpdatedAt = now
	if _, err := tx.ExecContext(ctx, `INSERT INTO services(uid,cluster_id,namespace,name,generation,revision,ports_json,created_at,updated_at)
		VALUES(?,?,?,?,?,?,?,?,?)
		ON CONFLICT(uid) DO UPDATE SET namespace=excluded.namespace,name=excluded.name,generation=excluded.generation,
		revision=excluded.revision,ports_json=excluded.ports_json,updated_at=excluded.updated_at`, service.UID, service.ClusterID,
		service.Namespace, service.Name, service.Generation, service.Revision, portsJSON, dbTime(service.CreatedAt), dbTime(now)); err != nil {
		return Service{}, fmt.Errorf("write service: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM endpoints WHERE service_uid=?`, service.UID); err != nil {
		return Service{}, fmt.Errorf("replace service endpoints: %w", err)
	}
	for _, endpoint := range service.Endpoints {
		if _, err := tx.ExecContext(ctx, `INSERT INTO endpoints(uid,service_uid,host,instance_generation,zone,created_at,updated_at)
			VALUES(?,?,?,?,?,?,?)`, endpoint.UID, endpoint.ServiceUID, endpoint.Host, endpoint.InstanceGeneration, endpoint.Zone,
			dbTime(now), dbTime(now)); err != nil {
			return Service{}, fmt.Errorf("write endpoint %q: %w", endpoint.UID, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return Service{}, fmt.Errorf("commit service: %w", err)
	}
	service.Ports = CanonicalPorts(service.Ports)
	sort.Slice(service.Endpoints, func(i, j int) bool { return service.Endpoints[i].UID < service.Endpoints[j].UID })
	return service, nil
}

// EndpointDelta describes a partial endpoint change for one service. Only the
// listed endpoints are touched, so two concurrent deltas that target different
// endpoint UIDs both survive: each runs inside its own transaction and never
// rewrites the other's rows.
type EndpointDelta struct {
	Generation int64
	Upserts    []Endpoint
	Deletes    []string
}

func (d EndpointDelta) validate(serviceUID string, fallbackGeneration int64) error {
	seen := make(map[string]struct{}, len(d.Upserts)+len(d.Deletes))
	for _, endpoint := range d.Upserts {
		if endpoint.ServiceUID == "" {
			endpoint.ServiceUID = serviceUID
		}
		if endpoint.ServiceUID != serviceUID {
			return fmt.Errorf("endpoint %q belongs to service %q", endpoint.UID, endpoint.ServiceUID)
		}
		if endpoint.InstanceGeneration == 0 {
			endpoint.InstanceGeneration = fallbackGeneration
		}
		if err := endpoint.Validate(); err != nil {
			return fmt.Errorf("endpoint %q: %w", endpoint.UID, err)
		}
		if _, ok := seen[endpoint.UID]; ok {
			return fmt.Errorf("duplicate endpoint uid %q", endpoint.UID)
		}
		seen[endpoint.UID] = struct{}{}
	}
	for _, uid := range d.Deletes {
		if err := validateID("endpoint uid", uid); err != nil {
			return err
		}
		if _, ok := seen[uid]; ok {
			return fmt.Errorf("endpoint %q is both upserted and deleted", uid)
		}
		seen[uid] = struct{}{}
	}
	return nil
}

// ApplyEndpointDelta transactionally upserts and deletes individual endpoints
// without replacing the rest of the service's endpoint set. The returned
// service is read after the writes inside the same transaction, so it reflects
// the committed result including any concurrent change that serialized before
// this one.
func (s *Store) ApplyEndpointDelta(ctx context.Context, serviceUID string, delta EndpointDelta) (Service, error) {
	if err := s.ensureOpen(); err != nil {
		return Service{}, err
	}
	if err := validateID("service uid", serviceUID); err != nil {
		return Service{}, err
	}
	if err := delta.validate(serviceUID, delta.Generation); err != nil {
		return Service{}, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Service{}, fmt.Errorf("begin endpoint delta transaction: %w", err)
	}
	defer tx.Rollback()
	// Sample the timestamp after the write connection is acquired so commits
	// that serialize behind this one observe a strictly later updated_at. The
	// discovery snapshot cache depends on that ordering.
	now := time.Now().UTC()
	var currentGeneration int64
	err = tx.QueryRowContext(ctx, `SELECT generation FROM services WHERE uid=?`, serviceUID).Scan(&currentGeneration)
	if errors.Is(err, sql.ErrNoRows) {
		return Service{}, ErrNotFound
	}
	if err != nil {
		return Service{}, fmt.Errorf("read service for endpoint delta: %w", err)
	}
	generation := delta.Generation
	if generation == 0 {
		generation = currentGeneration
	}
	if generation < currentGeneration {
		return Service{}, fmt.Errorf("%w: current=%d supplied=%d", ErrStaleGeneration, currentGeneration, generation)
	}
	for _, endpoint := range delta.Upserts {
		endpoint.ServiceUID = serviceUID
		if endpoint.InstanceGeneration == 0 {
			endpoint.InstanceGeneration = generation
		}
		var owner string
		err := tx.QueryRowContext(ctx, `SELECT service_uid FROM endpoints WHERE uid=?`, endpoint.UID).Scan(&owner)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return Service{}, fmt.Errorf("read existing endpoint %q: %w", endpoint.UID, err)
		}
		if err == nil && owner != serviceUID {
			return Service{}, fmt.Errorf("endpoint %q already belongs to service %q", endpoint.UID, owner)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO endpoints(uid,service_uid,host,instance_generation,zone,created_at,updated_at)
			VALUES(?,?,?,?,?,?,?)
			ON CONFLICT(uid) DO UPDATE SET host=excluded.host,instance_generation=excluded.instance_generation,
			zone=excluded.zone,updated_at=excluded.updated_at`,
			endpoint.UID, serviceUID, endpoint.Host, endpoint.InstanceGeneration, endpoint.Zone, dbTime(now), dbTime(now)); err != nil {
			return Service{}, fmt.Errorf("upsert endpoint %q: %w", endpoint.UID, err)
		}
	}
	for _, uid := range delta.Deletes {
		if _, err := tx.ExecContext(ctx, `DELETE FROM endpoints WHERE uid=? AND service_uid=?`, uid, serviceUID); err != nil {
			return Service{}, fmt.Errorf("delete endpoint %q: %w", uid, err)
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE services SET generation=?,revision=revision+1,updated_at=? WHERE uid=?`,
		generation, dbTime(now), serviceUID); err != nil {
		return Service{}, fmt.Errorf("advance service revision: %w", err)
	}
	service, err := serviceTx(ctx, tx, serviceUID)
	if err != nil {
		return Service{}, err
	}
	if err := tx.Commit(); err != nil {
		return Service{}, fmt.Errorf("commit endpoint delta: %w", err)
	}
	return service, nil
}

// ReplaceServiceEndpoints atomically replaces the complete endpoint set. The
// read of the existing service and the write happen in one transaction, so a
// stale in-memory read cannot erase an endpoint another writer added in
// between.
func (s *Store) ReplaceServiceEndpoints(ctx context.Context, serviceUID string, generation int64, endpoints []Endpoint) (Service, error) {
	if err := s.ensureOpen(); err != nil {
		return Service{}, err
	}
	if err := validateID("service uid", serviceUID); err != nil {
		return Service{}, err
	}
	seen := make(map[string]struct{}, len(endpoints))
	for i := range endpoints {
		endpoints[i].ServiceUID = serviceUID
		if endpoints[i].InstanceGeneration == 0 {
			endpoints[i].InstanceGeneration = generation
		}
		if err := endpoints[i].Validate(); err != nil {
			return Service{}, fmt.Errorf("endpoint %q: %w", endpoints[i].UID, err)
		}
		if _, ok := seen[endpoints[i].UID]; ok {
			return Service{}, fmt.Errorf("duplicate endpoint uid %q", endpoints[i].UID)
		}
		seen[endpoints[i].UID] = struct{}{}
	}
	now := time.Now().UTC()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Service{}, fmt.Errorf("begin endpoint replacement: %w", err)
	}
	defer tx.Rollback()
	// Sample after the write connection is acquired, matching ApplyEndpointDelta.
	now = time.Now().UTC()
	var currentGeneration int64
	err = tx.QueryRowContext(ctx, `SELECT generation FROM services WHERE uid=?`, serviceUID).Scan(&currentGeneration)
	if errors.Is(err, sql.ErrNoRows) {
		return Service{}, ErrNotFound
	}
	if err != nil {
		return Service{}, fmt.Errorf("read service for endpoint replacement: %w", err)
	}
	if generation < currentGeneration {
		return Service{}, fmt.Errorf("%w: current=%d supplied=%d", ErrStaleGeneration, currentGeneration, generation)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM endpoints WHERE service_uid=?`, serviceUID); err != nil {
		return Service{}, fmt.Errorf("clear service endpoints: %w", err)
	}
	for _, endpoint := range endpoints {
		if _, err := tx.ExecContext(ctx, `INSERT INTO endpoints(uid,service_uid,host,instance_generation,zone,created_at,updated_at)
			VALUES(?,?,?,?,?,?,?)`, endpoint.UID, serviceUID, endpoint.Host, endpoint.InstanceGeneration, endpoint.Zone,
			dbTime(now), dbTime(now)); err != nil {
			return Service{}, fmt.Errorf("write endpoint %q: %w", endpoint.UID, err)
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE services SET generation=?,revision=revision+1,updated_at=? WHERE uid=?`,
		generation, dbTime(now), serviceUID); err != nil {
		return Service{}, fmt.Errorf("advance service revision: %w", err)
	}
	service, err := serviceTx(ctx, tx, serviceUID)
	if err != nil {
		return Service{}, err
	}
	if err := tx.Commit(); err != nil {
		return Service{}, fmt.Errorf("commit endpoint replacement: %w", err)
	}
	return service, nil
}

// Service returns one local service and its endpoints. The row and its
// endpoints are read inside one transaction so a concurrent endpoint mutation
// cannot produce a torn view.
func (s *Store) Service(ctx context.Context, uid string) (Service, error) {
	if err := s.ensureOpen(); err != nil {
		return Service{}, err
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return Service{}, fmt.Errorf("begin service read: %w", err)
	}
	defer tx.Rollback()
	service, err := serviceTx(ctx, tx, uid)
	if err != nil {
		return Service{}, err
	}
	if err := tx.Commit(); err != nil {
		return Service{}, fmt.Errorf("commit service read: %w", err)
	}
	return service, nil
}

// ServiceVersion reports the lightweight optimistic-concurrency token of a
// service without reading its endpoints. Revision alone is not enough: a
// service can be deleted and recreated under the same UID, restarting the
// revision counter, so the update timestamp is part of the token.
func (s *Store) ServiceVersion(ctx context.Context, uid string) (int64, time.Time, error) {
	if err := s.ensureOpen(); err != nil {
		return 0, time.Time{}, err
	}
	var revision int64
	var updatedText string
	err := s.db.QueryRowContext(ctx, `SELECT revision,updated_at FROM services WHERE uid=?`, uid).Scan(&revision, &updatedText)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, time.Time{}, ErrNotFound
	}
	if err != nil {
		return 0, time.Time{}, fmt.Errorf("read service version: %w", err)
	}
	updatedAt, err := parseDBTime(updatedText)
	if err != nil {
		return 0, time.Time{}, err
	}
	return revision, updatedAt, nil
}

func serviceTx(ctx context.Context, tx *sql.Tx, uid string) (Service, error) {
	var service Service
	var portsJSON, createdText, updatedText string
	err := tx.QueryRowContext(ctx, `SELECT uid,cluster_id,namespace,name,generation,revision,ports_json,created_at,updated_at FROM services WHERE uid=?`, uid).
		Scan(&service.UID, &service.ClusterID, &service.Namespace, &service.Name, &service.Generation, &service.Revision,
			&portsJSON, &createdText, &updatedText)
	if errors.Is(err, sql.ErrNoRows) {
		return Service{}, ErrNotFound
	}
	if err != nil {
		return Service{}, fmt.Errorf("read service: %w", err)
	}
	if err := unmarshalJSON(portsJSON, &service.Ports); err != nil {
		return Service{}, err
	}
	service.CreatedAt, err = parseDBTime(createdText)
	if err != nil {
		return Service{}, err
	}
	service.UpdatedAt, err = parseDBTime(updatedText)
	if err != nil {
		return Service{}, err
	}
	service.Endpoints, err = serviceEndpointsTx(ctx, tx, uid)
	if err != nil {
		return Service{}, err
	}
	return service, nil
}

func (s *Store) ServiceByKey(ctx context.Context, key ServiceKey) (Service, error) {
	if err := key.Validate(); err != nil {
		return Service{}, err
	}
	var uid string
	err := s.db.QueryRowContext(ctx, `SELECT uid FROM services WHERE cluster_id=? AND namespace=? AND name=?`, s.clusterID, key.Namespace, key.Name).Scan(&uid)
	if errors.Is(err, sql.ErrNoRows) {
		return Service{}, ErrNotFound
	}
	if err != nil {
		return Service{}, fmt.Errorf("find service by key: %w", err)
	}
	return s.Service(ctx, uid)
}

func (s *Store) ListServices(ctx context.Context) ([]Service, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT uid FROM services WHERE cluster_id=? ORDER BY namespace,name,uid`, s.clusterID)
	if err != nil {
		return nil, fmt.Errorf("list services: %w", err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var uid string
		if err := rows.Scan(&uid); err != nil {
			return nil, fmt.Errorf("scan service id: %w", err)
		}
		ids = append(ids, uid)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate service ids: %w", err)
	}
	services := make([]Service, 0, len(ids))
	for _, uid := range ids {
		service, err := s.Service(ctx, uid)
		if err != nil {
			return nil, err
		}
		services = append(services, service)
	}
	return services, nil
}

func (s *Store) DeleteService(ctx context.Context, uid string) error {
	result, err := s.db.ExecContext(ctx, `DELETE FROM services WHERE uid=?`, uid)
	if err != nil {
		return fmt.Errorf("delete service: %w", err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("count deleted service: %w", err)
	}
	if count == 0 {
		return ErrNotFound
	}
	return nil
}

type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func serviceEndpointsTx(ctx context.Context, q queryer, serviceUID string) ([]Endpoint, error) {
	rows, err := q.QueryContext(ctx, `SELECT uid,service_uid,host,instance_generation,zone FROM endpoints WHERE service_uid=? ORDER BY uid`, serviceUID)
	if err != nil {
		return nil, fmt.Errorf("read endpoints: %w", err)
	}
	defer rows.Close()
	var endpoints []Endpoint
	for rows.Next() {
		var endpoint Endpoint
		if err := rows.Scan(&endpoint.UID, &endpoint.ServiceUID, &endpoint.Host, &endpoint.InstanceGeneration, &endpoint.Zone); err != nil {
			return nil, fmt.Errorf("scan endpoint: %w", err)
		}
		endpoints = append(endpoints, endpoint)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate endpoints: %w", err)
	}
	return endpoints, nil
}
