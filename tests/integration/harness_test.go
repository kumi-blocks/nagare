//go:build integration

package integration

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-events/go/cloudevent"
	"github.com/kumi-blocks/libs/kumi-events/go/consumer"
	"github.com/kumi-blocks/libs/kumi-keys/go/keys"
	"github.com/kumi-blocks/libs/kumi-keys/go/keys/vaulttransit"
	"github.com/kumi-blocks/libs/kumi-license/go/license"
	"github.com/kumi-blocks/libs/kumi-license/go/license/licensetest"
	"github.com/kumi-blocks/libs/kumi-openapi/go/apierr"
	"github.com/kumi-blocks/libs/kumi-store/go/outbox"
	"github.com/kumi-blocks/libs/kumi-store/go/postgres"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/registry"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"github.com/kumi-blocks/libs/kumi-testkit/go/authtest"
	"github.com/kumi-blocks/libs/kumi-testkit/go/kafkatest"
	"github.com/kumi-blocks/libs/kumi-testkit/go/tenanttest"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/kumi-blocks/nagare/internal/platform/bootstrap"
	"github.com/kumi-blocks/nagare/internal/platform/httpkit"
	"github.com/kumi-blocks/nagare/internal/webhooks/adapters/egress"
	"github.com/kumi-blocks/nagare/internal/webhooks/adapters/keyport"
	tenantcontracts "github.com/kumi-blocks/nagare/internal/webhooks/adapters/tenants"
	"github.com/kumi-blocks/nagare/internal/webhooks/adapters/vault"
	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
	"github.com/kumi-blocks/nagare/internal/webhooks/eventsapi"
	"github.com/kumi-blocks/nagare/internal/webhooks/httpapi"
)

const (
	maxInFlight      = 4
	circuitThreshold = 5
	dispatchTick     = 50 * time.Millisecond
	lease            = 3 * time.Second
	sendTimeout      = 2 * time.Second
	kuraSource       = "/kura"
	// requestIP is the address httptest gives to every request.
	requestIP = "192.0.2.1"
)

var allScopes = []string{"nagare:subscriptions:read", "nagare:subscriptions:write", "nagare:deliveries:read", "nagare:deliveries:write", "nagare:events:read"}

type nagare struct {
	t        *testing.T
	cfg      bootstrap.Config
	db       *postgres.DB
	jobs     *postgres.DB
	cipher   domain.SecretCipher
	registry *registry.Registry
	router   http.Handler
	license  *licenseFile
	recorder *apierr.Recorder
	// transactions counts what the API and the ingest open on db.
	transactions *transactionCounter
}

// licenseFile is the license the API reads, issued by a test key: a test expires it and the checker reads it again,
// as the hourly check does.
type licenseFile struct {
	t       *testing.T
	issuer  *licensetest.Issuer
	cfg     license.Config
	checker *license.Checker
	// registrySHA256 ties the license to a tenants file; empty, the license is for the feed of Kanri.
	registrySHA256 string
}

func newLicenseFile(t *testing.T, registrySHA256 string) *licenseFile {
	t.Helper()
	f := &licenseFile{
		t: t, issuer: licensetest.NewIssuer(t), cfg: license.Config{File: t.TempDir() + "/license.jwt", CheckEvery: time.Hour},
		registrySHA256: registrySHA256,
	}
	f.write(time.Now().Add(365 * 24 * time.Hour))
	checker, err := bootstrap.NewLicenseChecker(f.cfg, f.issuer.BuildVerifier(t), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	f.checker = checker
	return f
}

func (f *licenseFile) write(expiresAt time.Time) {
	f.t.Helper()
	claims := licensetest.BuildLicense([]string{"kura"}, time.Now().Add(-48*time.Hour), expiresAt)
	claims.RegistrySHA256 = f.registrySHA256
	if err := os.WriteFile(f.cfg.File, f.issuer.Issue(f.t, claims), 0o600); err != nil {
		f.t.Fatal(err)
	}
}

func (f *licenseFile) expire() {
	f.t.Helper()
	f.write(time.Now().Add(-time.Minute))
	if err := f.checker.Check(context.Background()); err != nil {
		f.t.Fatal(err)
	}
}

func startNagare(t *testing.T) *nagare {
	t.Helper()
	return startNagareOn(t, appURL)
}

// startNagareOn reaches the database of the API and of the ingest through databaseURL.
func startNagareOn(t *testing.T, databaseURL string) *nagare {
	t.Helper()
	return startNagareWith(t, broker, databaseURL, baseSchema, buildGate(t, tenants), tenants.Registry, newVaultCipher(t))
}

// buildGate is the request resolver bootstrap builds over the tenant registry.
func buildGate(t *testing.T, fixture *tenanttest.Fixture) tenancy.Resolver {
	t.Helper()
	gate, err := fixture.BuildGate()
	if err != nil {
		t.Fatal(err)
	}
	return gate
}

// transactionCounter counts the transactions of each tenant, by the tenant scope kumi-store sets when one starts.
type transactionCounter struct {
	mu       sync.Mutex
	byTenant map[string]int
}

func (c *transactionCounter) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.Contains(data.SQL, "set_config('kumi.tenant_id'") && len(data.Args) > 0 {
		tenantID, _ := data.Args[0].(string)
		c.mu.Lock()
		c.byTenant[tenantID]++
		c.mu.Unlock()
	}
	return ctx
}

func (c *transactionCounter) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (c *transactionCounter) count(tenant tenancy.Tenant) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.byTenant[tenant.ID.String()]
}

// openDB opens a pool on databaseURL over the product's schemas under base, as bootstrap does.
func openDB(t *testing.T, databaseURL, base string, counter *transactionCounter) *postgres.DB {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	if counter != nil {
		cfg.ConnConfig.Tracer = counter
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return postgres.NewDB(pool, postgres.WithSchema(base, "nagare"))
}

// newVaultCipher seals with the key port on Vault Transit and still reads the vault:v<n>: secrets written before it.
func newVaultCipher(t *testing.T) *keyport.Cipher {
	t.Helper()
	port, err := keys.Open(context.Background(), keys.Config{
		Provider:    vaulttransit.ProviderName,
		CipherKey:   transitKey,
		DEKCacheTTL: time.Minute,
		Vault:       keys.VaultConfig{Address: vaultAddress, Token: vaultToken, TransitMount: "transit"},
	}, vaulttransit.Factory{})
	if err != nil {
		t.Fatal(err)
	}
	legacy, err := newLegacyVault()
	if err != nil {
		t.Fatal(err)
	}
	return keyport.NewCipher(port.Cipher(), map[string]keyport.LegacyReader{"vault:": legacy})
}

func newLegacyVault() (*vault.TransitCipher, error) {
	return vault.NewTransitCipher(vault.Config{Address: vaultAddress, Token: vaultToken, Mount: "transit", Key: transitKey})
}

// startNagareWith runs the API and the ingest consumer on the API's role and the schemas under base, with the given
// request resolver, tenant registry and secret cipher. The dispatch and cleanup run on the jobs role, as the workers do.
func startNagareWith(t *testing.T, kafka *kafkatest.Broker, databaseURL, base string, resolver tenancy.Resolver, reg *registry.Registry, cipher domain.SecretCipher) *nagare {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	logger := slog.New(slog.DiscardHandler)
	cfg := bootstrap.Config{
		KafkaBrokers:     kafka.Seeds,
		KafkaGroupSuffix: "-" + ids.NewV7().String(),
		RetrySchedule:    []time.Duration{200 * time.Millisecond, 400 * time.Millisecond},
		CircuitThreshold: circuitThreshold,
		CircuitBaseDelay: 300 * time.Millisecond,
		CircuitMaxDelay:  time.Second,
		DeliveryMaxAge:   time.Hour,
		Lease:            lease,
		MaxInFlight:      maxInFlight,
		DispatchInterval: dispatchTick,
		SendTimeout:      sendTimeout,
		MaxSubscriptions: 20,
		Retention:        30 * 24 * time.Hour,
		CleanupInterval:  200 * time.Millisecond,
	}
	createConsumerTopics(t, kafka, eventsapi.ConsumerName+cfg.KafkaGroupSuffix)
	transactions := &transactionCounter{byTenant: map[string]int{}}
	n := &nagare{
		t: t, cfg: cfg, db: openDB(t, databaseURL, base, transactions), jobs: openDB(t, jobsURL, base, nil), cipher: cipher, registry: reg,
		license: newLicenseFile(t, ""), recorder: apierr.NewRecorder(), transactions: transactions,
	}
	n.router = n.recorder.Wrap(n.newRouter(resolver))
	t.Cleanup(n.checkAnsweredCodes)
	ingest, err := bootstrap.NewIngestConsumer(n.db, reg, nil, cfg, logger)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = ingest.Run(ctx)
	}()
	t.Cleanup(func() { cancel(); <-done })
	return n
}

// createConsumerTopics creates the retry and dead letter topics of the ingest consumer group, which the broker does
// not create on first use.
func createConsumerTopics(t *testing.T, kafka *kafkatest.Broker, group string) {
	t.Helper()
	err := kafka.CreateTopics(context.Background(), topicPartitions, consumer.BuildRetryTopic(group), consumer.BuildDeadLetterTopic(group))
	if err != nil {
		t.Fatal(err)
	}
}

// newRouter is the API as bootstrap builds it, with the test license.
func (n *nagare) newRouter(resolver tenancy.Resolver) http.Handler {
	n.t.Helper()
	logger := slog.New(slog.DiscardHandler)
	routes, err := bootstrap.NewWebhookRoutes(n.db, n.cipher, newPolicy(n.t), n.license.checker, tenantcontracts.NewContracts(n.registry), n.cfg, logger)
	if err != nil {
		n.t.Fatal(err)
	}
	router, err := bootstrap.NewAPIRouter(bootstrap.APIRouterConfig{
		Routes: routes, Verifier: authtest.NewVerifier(), Resolver: resolver, DocsMode: httpkit.DocsProtected, Logger: logger,
	})
	if err != nil {
		n.t.Fatal(err)
	}
	return router
}

// checkAnsweredCodes is the contract test of every integration test: a route that answered a code its operation
// does not declare fails the test that made it answer.
func (n *nagare) checkAnsweredCodes() {
	spec, err := httpapi.ExportSpec()
	if err != nil {
		n.t.Fatal(err)
	}
	undeclared, err := n.recorder.FindUndeclared(spec)
	if err != nil || len(undeclared) > 0 {
		n.t.Errorf("codes answered but not declared: %v %v", undeclared, err)
	}
}

func newPolicy(t *testing.T) *egress.Policy {
	t.Helper()
	policy, err := egress.NewPolicy(nil, []string{"127.0.0.1/32"})
	if err != nil {
		t.Fatal(err)
	}
	return policy
}

// startDispatch runs the dispatch of one tenant, as the delivery worker does, until the returned stop is called.
func (n *nagare) startDispatch(tenant tenancy.Tenant, ep *endpoint) (stop func()) {
	n.t.Helper()
	sender := egress.NewSender(newPolicy(n.t), egress.SenderConfig{Timeout: sendTimeout, TLSConfig: ep.clientTLS()}, clock.System())
	loop, err := bootstrap.NewDispatchLoop(n.jobs, n.cipher, sender, n.registry, make(chan struct{}, 32), n.cfg, "kumi-nagare/test", slog.New(slog.DiscardHandler))
	if err != nil {
		n.t.Fatal(err)
	}
	return n.runLoop(tenant, loop)
}

// startCleanup runs the cleanup of one tenant, which turns the pending deliveries past their window into dead ones.
func (n *nagare) startCleanup(tenant tenancy.Tenant) {
	n.t.Helper()
	loop, err := bootstrap.NewCleanupLoop(n.jobs, n.cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		n.t.Fatal(err)
	}
	n.runLoop(tenant, loop)
}

func (n *nagare) runLoop(tenant tenancy.Tenant, loop bootstrap.TenantLoop) (stop func()) {
	ctx, cancel := context.WithCancel(tenancy.WithTenant(context.Background(), tenant))
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(loop.Interval)
		defer ticker.Stop()
		for {
			_ = loop.Run(ctx)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	var once sync.Once
	stop = func() { once.Do(func() { cancel(); <-done }) }
	n.t.Cleanup(stop)
	return stop
}

type apiResponse struct {
	status int
	body   []byte
}

func (n *nagare) call(tenant tenancy.Tenant, method, path string, body any) apiResponse {
	n.t.Helper()
	return n.callWith(n.router, tenant, method, path, body, allScopes...)
}

// callWith sends to router; no scopes means no token.
func (n *nagare) callWith(router http.Handler, tenant tenancy.Tenant, method, path string, body any, scopes ...string) apiResponse {
	n.t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			n.t.Fatal(err)
		}
		reader = bytes.NewReader(raw)
	}
	req := httptest.NewRequest(method, path, reader)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if len(scopes) > 0 {
		req.Header.Set("Authorization", "Bearer "+authtest.Default().SignToken(authtest.Token{TenantID: tenant.ID, Scopes: scopes, Name: testActorName}))
	}
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	return apiResponse{status: rec.Code, body: rec.Body.Bytes()}
}

func (n *nagare) callJSON(tenant tenancy.Tenant, method, path string, body any, wantStatus int, dst any) {
	n.t.Helper()
	resp := n.call(tenant, method, path, body)
	if resp.status != wantStatus {
		n.t.Fatalf("%s %s: status %d, want %d: %s", method, path, resp.status, wantStatus, resp.body)
	}
	if dst != nil {
		if err := json.Unmarshal(resp.body, dst); err != nil {
			n.t.Fatal(err)
		}
	}
}

func (n *nagare) subscribe(tenant tenancy.Tenant, ep *endpoint, eventTypes ...string) httpapi.SubscriptionWithSecret {
	n.t.Helper()
	var created httpapi.SubscriptionWithSecret
	n.callJSON(tenant, http.MethodPost, "/nagare/v1/subscriptions", map[string]any{"url": ep.server.URL + "/hooks", "event_types": eventTypes}, http.StatusCreated, &created)
	secret, err := domain.ParseSecret(created.Secret)
	if err != nil {
		n.t.Fatal(err)
	}
	ep.addSecret(secret)
	return created
}

func (n *nagare) listDeliveries(tenant tenancy.Tenant, subscriptionID string, status string) []httpapi.Delivery {
	n.t.Helper()
	path := "/nagare/v1/subscriptions/" + subscriptionID + "/deliveries?limit=100"
	if status != "" {
		path += "&status=" + status
	}
	var list httpapi.DeliveryList
	n.callJSON(tenant, http.MethodGet, path, nil, http.StatusOK, &list)
	return list.Data
}

type endpointMode int32

const (
	modeUp endpointMode = iota
	modeDown
	modeDrop
	modeHang
	modeGone
	modeGarbage
)

// endpoint is a client's webhook receiver: it verifies each request as the Standard Webhooks libraries do and
// counts what it got per webhook-id.
type endpoint struct {
	t        *testing.T
	server   *httptest.Server
	mode     atomic.Int32
	inFlight atomic.Int32
	maxSeen  atomic.Int32
	hanging  chan struct{}

	mu        sync.Mutex
	secrets   [][]byte
	requests  map[string]int
	accepted  map[string]int
	badSigned []string
}

func newEndpoint(t *testing.T) *endpoint {
	t.Helper()
	ep := &endpoint{t: t, requests: map[string]int{}, accepted: map[string]int{}, hanging: make(chan struct{})}
	ep.server = httptest.NewTLSServer(http.HandlerFunc(ep.serve))
	t.Cleanup(ep.server.Close)
	return ep
}

func (e *endpoint) clientTLS() *tls.Config {
	return &tls.Config{RootCAs: e.server.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs, MinVersion: tls.VersionTLS12}
}

func (e *endpoint) setMode(mode endpointMode) { e.mode.Store(int32(mode)) }

func (e *endpoint) addSecret(secret []byte) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.secrets = append(e.secrets, secret)
}

func (e *endpoint) serve(w http.ResponseWriter, r *http.Request) {
	current := e.inFlight.Add(1)
	defer e.inFlight.Add(-1)
	for {
		seen := e.maxSeen.Load()
		if current <= seen || e.maxSeen.CompareAndSwap(seen, current) {
			break
		}
	}
	body, _ := io.ReadAll(r.Body)
	id := r.Header.Get("webhook-id")
	e.mu.Lock()
	e.requests[id]++
	if !e.verify(r.Header, body) {
		e.badSigned = append(e.badSigned, id)
	}
	e.mu.Unlock()
	switch endpointMode(e.mode.Load()) {
	case modeDown:
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	case modeGone:
		w.WriteHeader(http.StatusGone)
		return
	case modeGarbage:
		if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
			_, _ = conn.Write([]byte("HTTP/1.1 200 OK\r\n" + strings.Repeat("\xff\x00é", 300) + "\r\n\r\n"))
			_ = conn.Close()
		}
		return
	case modeDrop:
		if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
			_ = conn.Close()
		}
		return
	case modeHang:
		select {
		case <-e.hanging:
		case <-r.Context().Done():
			return
		}
	}
	e.mu.Lock()
	e.accepted[id]++
	e.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

// verify checks a request the way a client would: the timestamp is recent, one of the v1 signatures is the
// HMAC-SHA256 of id.timestamp.body with a known secret, and the body is the event the id names.
func (e *endpoint) verify(header http.Header, body []byte) bool {
	id, ts := header.Get("webhook-id"), header.Get("webhook-timestamp")
	seconds, err := strconv.ParseInt(ts, 10, 64)
	if err != nil || time.Since(time.Unix(seconds, 0)).Abs() > 5*time.Minute {
		return false
	}
	var event struct {
		ID          string `json:"id"`
		SpecVersion string `json:"specversion"`
	}
	if json.Unmarshal(body, &event) != nil || event.ID != id || event.SpecVersion != "1.0" || header.Get("Content-Type") != "application/cloudevents+json" {
		return false
	}
	for _, signature := range strings.Fields(header.Get("webhook-signature")) {
		version, value, ok := strings.Cut(signature, ",")
		if !ok || version != "v1" {
			continue
		}
		got, err := base64.StdEncoding.DecodeString(value)
		if err != nil {
			continue
		}
		for _, secret := range e.secrets {
			mac := hmac.New(sha256.New, secret)
			mac.Write([]byte(id + "." + ts + "." + string(body)))
			if hmac.Equal(got, mac.Sum(nil)) {
				return true
			}
		}
	}
	return false
}

func (e *endpoint) countAccepted(id string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.accepted[id]
}

func (e *endpoint) countRequests() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	total := 0
	for _, n := range e.requests {
		total += n
	}
	return total
}

func (e *endpoint) countRequestsFor(id string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.requests[id]
}

func (e *endpoint) listAccepted() map[string]int {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make(map[string]int, len(e.accepted))
	for id, n := range e.accepted {
		out[id] = n
	}
	return out
}

func (e *endpoint) listBadSigned() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.badSigned...)
}

type kuraEvent struct {
	id        ids.UUID
	eventType string
	payload   []byte
	at        time.Time
}

func newTransactionEvent() kuraEvent {
	id := ids.NewV7()
	return kuraEvent{id: id, eventType: "kura.transaction.created.v1", payload: []byte(`{"id":"` + id.String() + `","status":"posted"}`), at: time.Now()}
}

func newHoldEvent(eventType, reason string) kuraEvent {
	id := ids.NewV7()
	return kuraEvent{id: id, eventType: eventType, payload: []byte(`{"id":"` + id.String() + `","cancel_reason":"` + reason + `"}`), at: time.Now()}
}

func publish(t *testing.T, tenant tenancy.Tenant, events ...kuraEvent) {
	t.Helper()
	publishTo(t, broker, tenant, events...)
}

func publishTo(t *testing.T, kafka *kafkatest.Broker, tenant tenancy.Tenant, events ...kuraEvent) {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(kafka.Seeds...))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	records := make([]*kgo.Record, 0, len(events))
	for _, e := range events {
		aggregate, topic := "transaction", "kura.transaction.v1"
		if strings.HasPrefix(e.eventType, "kura.hold.") {
			aggregate, topic = "hold", "kura.hold.v1"
		}
		record, err := cloudevent.BuildRecord(kuraSource, outbox.Message{
			ID: e.id, TenantID: tenant.ID, AggregateType: aggregate, AggregateID: e.id.String(), AggregateVersion: 1,
			EventType: e.eventType, Topic: topic, Payload: e.payload, CreatedAt: e.at,
		})
		if err != nil {
			t.Fatal(err)
		}
		records = append(records, record)
	}
	if err := client.ProduceSync(context.Background(), records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

func waitFor(t *testing.T, what string, timeout time.Duration, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (e *endpoint) replaceSecrets(secrets ...[]byte) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.secrets = secrets
}

func queryAdmin(t *testing.T, dst any, sql string, args ...any) {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), adminURL)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := pool.QueryRow(context.Background(), sql, args...).Scan(dst); err != nil {
		t.Fatal(err)
	}
}

func execAdmin(t *testing.T, sql string, args ...any) {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), adminURL)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatal(err)
	}
}
