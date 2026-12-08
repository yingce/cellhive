// Package config loads CellHive configuration from environment.
package config

import (
	"crypto/hkdf"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"cellhive/internal/imageformat"
)

// Config is the cell-agent runtime configuration.
type Config struct {
	SandboxRegistryHost     string
	SandboxRegistryUpstream string
	SandboxRegistryUntag    bool
	SandboxRegistryPushFile string
	SandboxPrepareURL       string
	SandboxPrepareKey       string
	SandboxPullUsername     string
	SandboxPullPassword     string

	D1PITR               bool
	coordinationError    error
	CoordinationBackend  string
	CoordinationRedisURL string
	CoordinationRegion   string
	ScheduleMode         string
	ScheduleRedisURL     string
	ScheduleRegion       string
	NodeID               string
	SessionID            string
	Advertise            string
	PeerURL              string
	DataDir              string

	// Durability is the write-acknowledgement posture:
	//   "auto"   (default) - fleet when a live follower exists, else bucket
	//   "fleet"            - require a follower fsync for ordinary writes.
	//   "bucket"           - skip peers and use the bucket posture.
	Durability string

	// DoTicketSecret signs short-lived DO owner tickets (ADR-105). Empty falls
	// back to ScopeSecret.
	DoTicketSecret string
	// DOObjectIndex persists a do-runtime's object registry in the bucket so a
	// cold start can enumerate objects without asking every runtime (ADR-108).
	DOObjectIndex bool

	// RebalanceInterval enables the ownership rebalance loop (0 = off).
	RebalanceInterval time.Duration
	// RebalanceMaxMove caps how many idle cells one rebalance pass releases.
	RebalanceMaxMove int
	// PlacementWeight is this node's ownership share (0 = CPU count).
	PlacementWeight int
	// PlacementAZ is this node's failure domain (rack/zone). When set, follower
	// selection prefers a different AZ so one zone loss cannot take all replicas
	// (ADR-151). Empty = no preference.
	PlacementAZ string

	// MaxOpenCells caps the number of cached cell handles (0 = unlimited).
	// The default is 128; the LRU sweeper closes excess handles.
	MaxOpenCells               int
	HydrateParallel            int
	HydrateInteractiveParallel int
	HydrateTimeout             time.Duration
	RestoreParallel            int
	// CellDiskMax bounds the bytes of cell files on this node (0 = unlimited).
	// When exceeded, the janitor deletes least-recently-used files for scopes
	// this node does not own (ADR-122).
	CellDiskMax int64
	// CellDiskSweep is the janitor interval (default 60s).
	CellDiskSweep time.Duration
	// DiskHigh is the disk-bytes high watermark (0 = off). Above it the node
	// reports overloaded (refuses new claims) and releases idle owned cells
	// (ADR-123).
	DiskHigh int64
	// ForgetOnLoss deletes a cell's local files when this node loses ownership
	// (default true). With the disk budget enabled this can be turned off so a
	// same-node re-ownership is a local reopen instead of a bucket restore.
	ForgetOnLoss bool
	// CellIdleTTL closes a cached cell handle after this long without use
	// (0 = never; eviction is off by default).
	CellIdleTTL time.Duration

	// CaptureGroupCommitWait is the WAL coalescing window for backend-A capture
	// (0 = default 2ms). Larger batches more transactions per LTX segment at the
	// cost of per-write latency.
	CaptureGroupCommitWait time.Duration
	// CaptureSnapshotMaxBytes is the fail-closed budget for one full-page
	// snapshot (0 = unlimited). Streaming bounds memory; this bounds mistakes.
	CaptureSnapshotMaxBytes int64
	// CaptureEpochSnapshotMaxBytes is the logical-image budget for an explicit
	// whole-database L9 (admin --snapshot) and for a newly synthesized fold L9,
	// and the stored-byte budget of that one snapshot. Larger images are not
	// published as L9: --snapshot skips, and fold publishes the same inputs at
	// L2. Copying an existing L9 does not use it. Fold L2 chunks do not use it.
	// A production epoch open writes a continuation and does not consult it.
	CaptureEpochSnapshotMaxBytes int64
	// CaptureL9OnEvict is parsed for compatibility only. Automatic Fold now
	// runs after epoch takeover, never from idle eviction.
	CaptureL9OnEvict bool
	// EpochGCInterval enables background epoch GC (0 disables). GC only removes
	// epochs older than the current/previous one once the current epoch has a
	// complete snapshot.
	EpochGCInterval time.Duration
	// EpochGCInitial delays the first GC pass. EpochGCKeepPrevious retains the
	// epoch before the current one as a safety net (celld keeps it as well).
	EpochGCInitial      time.Duration
	EpochGCKeepPrevious int
	// CaptureSnapshotPartBytes overrides the snapshot part budget (0 = 8MiB).
	CaptureSnapshotPartBytes int
	// CapturePipelineThreshold is the commit latency above which capture keeps
	// several LTX chunks in flight (0 = default 8ms).
	CapturePipelineThreshold time.Duration

	// MetricsNSMax bounds the number of namespace label values in /metrics so
	// a tenant-attributable metric cannot blow up Prometheus cardinality; names
	// beyond the cap are reported as ns="other". 0 disables the cap.
	MetricsNSMax int

	// BindingCacheTTL caches scoped-token binding declarations so a hot write
	// path does not read the control cell on every request. 0 disables it.
	BindingCacheTTL time.Duration

	// UploadShards is the number of parallel bucket-upload lanes. Independent
	// cells hash to different lanes so they commit concurrently; per-scope order
	// is preserved. 0 = auto (NumCPU, capped at 8).
	UploadShards int
	// UploadInterval is the idle flush period for bucket uploads (default 30s).
	// The segment cap is CompactionMinObjects. A spooled write, including a
	// single-node commit and a commit with no follower, joins that flush.
	// EnqueueWait remains for a spool that cannot persist the segment.
	UploadInterval time.Duration

	// S3 and native OSS/COS authority providers; empty uses local filesystem.
	// Unsupported schemes fail startup.
	BucketURL           string
	AuthorityMode       string
	AuthorityReclaimACK string
	BucketDir           string
	S3Endpoint          string
	S3Region            string
	S3AccessKey         string
	S3SecretKey         string
	S3PathStyle         bool
	OSSEndpoint         string
	OSSAccessKey        string
	OSSSecretKey        string
	COSEndpoint         string
	COSAccessKey        string
	COSSecretKey        string

	// Follower spool for replicated segments.
	PeerSpoolDir string

	// PeerLatency injects a synthetic one-way delay on every peer replication
	// call (request + ack = 2x). Zero means a real loopback/LAN connection.
	PeerLatency time.Duration

	// PeerPipeline is how many batches may be in flight per ordered peer lane.
	// 1 disables pipelining; higher values hide RTT on high-latency links.
	PeerPipeline int

	// PeerHedgeMS controls the adaptive peer hedge (ADR-164): -1 adaptive
	// (celld CELLD_LOG_HEDGE_MS semantics), 0 off (fan out to every follower),
	// >0 a fixed duplicate-copy delay in milliseconds.
	PeerHedgeMS int
	// PeerHedgeMaxMS caps the adaptive wait.
	PeerHedgeMaxMS int

	// OpenTelemetry OTLP/HTTP export (ADR-167). Empty endpoint disables it.
	OTLPEndpoint     string
	OTLPHeaders      map[string]string
	TraceSampleRatio float64
	ServiceName      string
	// OTLPLogs selects OTLP log export (ADR-172): off (default), tail (only
	// workers with an active tail subscription) or all.
	OTLPLogs string
	// LogRegisterURLs lists the direct cell-agent origins used by runtime Tail
	// registration. The first live node is the preferred OTLP exporter.
	LogRegisterURLs []string

	// Leases.
	LeaseTTL time.Duration

	// HyperdriveMode selects how Hyperdrive bindings are rendered:
	// "direct" (default, origin URL) or "proxy" (rewrite to HyperdriveProxy).
	HyperdriveMode string
	// HyperdriveProxy holds the pooler endpoint(s) used in "proxy" mode.
	// A bare host:port is PostgreSQL (back-compat); explicit
	// scheme://host:port entries allow one variable to carry both protocols,
	// e.g. "postgres://proxysql:6133,mysql://proxysql:6033". Omit a protocol to
	// fail that scheme closed.
	HyperdriveProxy string
	// HyperdriveDBMode selects the database name sent to a PostgreSQL pooler in
	// proxy mode: "origin" preserves the origin database name (default);
	// "binding" rewrites it to hd_<resource> so multiple origins that share a
	// database name can be mapped independently.
	HyperdriveDBMode string
	// ProxySQLAdmin is one or more comma-separated ProxySQL admin DSNs. When set,
	// Hyperdrive resource create/delete and the periodic reconcile update
	// mysql_servers/mysql_users or pgsql_servers/pgsql_users on every endpoint
	// and reload the corresponding runtime tables.
	ProxySQLAdmin string
	// ProxySQLSave persists admin changes with SAVE ... TO DISK.
	ProxySQLSave bool
	// HyperdriveManagedUsers creates a per-binding origin DB role and gives
	// workers only the generated user/password. Requires the sealed origin URL
	// to have CREATE USER/GRANT privileges.
	HyperdriveManagedUsers bool
	// TimerInterval enables the local due-dispatch loop (0 disables). DispatchURL
	// is the logical endpoint due timers are POSTed to (empty = log only).
	TimerInterval time.Duration
	DispatchURL   string
	// QueueInterval enables the queue consumer loop (0 disables): it polls
	// registered queues and dispatches claimed batches to DispatchURL.
	QueueInterval time.Duration
	// Queue knobs (ADR-152): batch size / visibility lease / retry delay. Zero
	// values keep the store defaults.
	QueueBatch      int
	QueueLease      time.Duration
	QueueRetryDelay time.Duration
	// TimerBatch/TimerFiredTTL bound one due-dispatch pass and how long a fired
	// marker is kept (ADR-152). Cron retries use a fixed six-failure ceiling.
	TimerBatch    int
	TimerFiredTTL time.Duration
	// Waker knobs (ADR-152): batch, fired marker TTL and the error-backoff cap.
	WakerBatch      int
	WakerFiredTTL   time.Duration
	WakerBackoffMax time.Duration
	// NSRPS/NSBurst are the per-namespace write-rate admission limits (ADR-035).
	// NSRPS <= 0 disables admission.
	NSRPS   float64
	NSBurst float64
	// LogBufferEntries/LogBufferWorkers bound the in-memory log tail buffer.
	LogBufferEntries int
	LogBufferWorkers int
	// WorkflowRetention prunes terminal workflow instances older than this
	// (0 = keep forever).
	WorkflowRetention time.Duration
	// Autoscaler capacity targets (roadmap P4).
	AutoscaleMin      int
	AutoscaleMax      int
	CellsPerNode      int
	AutoscaleInterval time.Duration
	// AutoscaleCooldown suppresses an action change for this long (0 = off,
	// ADR-151).
	AutoscaleCooldown time.Duration
	// CronInterval enables the cron scheduler loop (0 disables): it materializes
	// due cron slots as timers (ADR-076).
	CronInterval time.Duration
	// DoRuntimes is the do-runtime task list used for Durable Object placement
	// (ADR-080). Empty disables the /v1/do/invoke proxy.
	DoRuntimes []string
	// BaseDomain enables built-in worker domains (<ns>-<worker>.<base>); the edge
	// configures the wildcard itself (ADR-132). Empty disables built-in domains.
	BaseDomain string
	// AllowInsecureDefaults permits the well-known development fleet secrets
	// (local-admin-token/dev-internal-token/...). Off by default: a real
	// deployment must set its own tokens, otherwise the admin plane would be
	// reachable with a publicly known credential (ADR-134).
	AllowInsecureDefaults bool

	// CellWALCheckpointBytes bounds a captured cell's WAL by truncating it once
	// it grows past this size (0 = disabled, ADR-134).
	CellWALCheckpointBytes int64

	// AutoCreateApp lets a deploy create the app row on first use, so a fresh
	// install can deploy straight into a namespace (e.g. "root").
	AutoCreateApp bool

	// DoEagerRestart eagerly restarts a worker's Durable Objects on deploy
	// (ADR-082). Default false keeps the lazy per-facet restart.
	DoEagerRestart bool
	// WakeRepairInterval enables the bounded local wake-index repair loop
	// (ADR-177, 0 disables); WakeRepairBatch caps cells examined per pass.
	WakeRepairInterval time.Duration
	WakeRepairBatch    int

	// WakerInterval enables the single-fleet-waker loop (0 disables); WakerTTL is
	// its bucket lease TTL.
	WakerInterval time.Duration
	WakerTTL      time.Duration

	// DrainTTL is how long the bucket drain token stays valid; DrainWait is the
	// shutdown budget to acquire it before proceeding best-effort.
	DrainTTL  time.Duration
	DrainWait time.Duration

	// CompactionTimeout bounds one L0→L1 promotion. Background promotion
	// follows a durable L0 upload and does not publish L2 or L3.
	CompactionTimeout     time.Duration
	CompactionMinSegments int
	// CompactionMinBytes starts an L1 promotion. It does not slice the batch.
	CompactionMinBytes int64
	// CompactionMinObjects is the shared count: async L0 upload flushes at this
	// many segments, and L1 starts when this many L0 files remain past the L1
	// cursor. The cursor is recounted after each L0 upload and each L1.
	CompactionMinObjects int

	// Paged cold restore (ADR-160). PagedRestore enables the fault-in VFS for
	// cell-agent cells whose restore chain is at least PagedMinBytes; smaller
	// chains are cloned whole. PagedHydrateMBPS is the background fill rate
	// (0 = keep the file sparse and fault every cold page).
	PagedRestore     bool
	PagedMinBytes    int64
	PagedHydrateMBPS int
	// PagedReadAheadBytes bounds one prefetch window in decoded page bytes.
	PagedReadAheadBytes int64
	// PagedPrefetchWorkers bounds concurrent child prefetches.
	PagedPrefetchWorkers int

	// BundleGC removes content-addressed bundles no longer referenced by any
	// worker version (ADR-110). Zero interval disables it; Grace is how long an
	// unreferenced bundle is kept before deletion (protects a just-uploaded
	// bundle from a deploy race).
	BundleGCInterval time.Duration
	BundleGCGrace    time.Duration

	// Listeners. All internal Go<->Go traffic (peer replication, DO WAL/claim/
	// restore, owner forwarding) is HTTP on RESTAddr; there is no separate gRPC
	// plane (ADR-136).
	RESTAddr  string // :7001 internal workerd bindings + Go<->Go
	AdminAddr string // :8082 admin/control (native + Cloudflare-compatible routes)

	// RootKey is the single platform root secret (base64 or hex, >=16 bytes;
	// 32 recommended). Every role credential below is HKDF-derived from it, so
	// production sets exactly one secret (ADR-137). Empty disables the derived
	// credentials and Validate rejects it unless AllowInsecureDefaults.
	RootKey string

	// Role-scoped platform credentials (Tier-1, ADR-075), all derived from
	// RootKey unless explicitly overridden. They are never shared across roles.
	TokenPeer     string
	TokenInternal string
	TokenDispatch string
	// TokenLog authorizes the bounded log-ingest endpoint only (/v1/internal/logs);
	// it is exposed to loaded workers (low blast radius) unlike the other tokens.
	TokenLog string

	// AdminToken is the root-derived bootstrap admin JWT signing key (ADR-304),
	// not a static bearer credential and never sent directly on a request.
	AdminToken string

	// AuditRetention is how long control-plane audit records are kept (0 keeps
	// forever). Pruning runs hourly in the background.
	AuditRetention time.Duration

	// ScopeSecret retains the legacy derivation used by persistent Hyperdrive
	// credentials. New JWTs use BindingSigningKey, not this value.
	ScopeSecret string
	// BindingSigningKey signs platform binding JWTs; ScopeSecret retains its
	// existing derivation for persisted database credentials.
	BindingSigningKey string
	// Hosted Images delivery settings are shared by all cell-agent replicas.
	ImagesVariants    string
	ImagesSigningKeys []string

	// SecretKey is the control-plane secret root key (base64/hex, 32 bytes),
	// derived from RootKey. It lives outside the cell and wraps per-secret data
	// keys.
	SecretKey string
}

// DevRootKey is the well-known local-development root. Validate rejects it
// unless CELLHIVE_ALLOW_INSECURE_DEFAULTS is set, so a real deployment cannot
// silently run on it (ADR-137).
const DevRootKey = "cellhive-dev-root-key-000000000000"

// Credentials holds the per-role secrets derived from the platform root key.
// Every CellHive component loads the same CELLHIVE_ROOT_KEY and derives the
// same values, so one secret replaces the per-role env vars (ADR-137).
type Credentials struct {
	Peer      string
	Internal  string
	Dispatch  string
	Log       string
	Admin     string
	Scope     string
	Binding   string
	DoTicket  string
	SecretKey string
}

// legacyEnv maps variables that were removed or renamed to the replacement to
// use. A deployment that still sets one is silently misconfigured otherwise
// (e.g. a token that no longer matches, or rate limiting that stays off), so
// every component warns about them at startup.
var legacyEnv = map[string]string{
	"CELLHIVE_ADMIN_TOKEN":            "removed: use a root-derived admin JWT or registered issuer JWT (ADR-304)",
	"CELLHIVE_OIDC_JWKS_URL":          "removed: use registered issuer JWTs (ADR-304)",
	"CELLHIVE_OIDC_ISSUER":            "removed: use registered issuer JWTs (ADR-304)",
	"CELLHIVE_OIDC_AUDIENCE":          "removed: JWT audience is cellhive (ADR-304)",
	"CELLHIVE_GRPC_ADDR":              "removed: internal traffic is HTTP on CELLHIVE_REST_ADDR (ADR-136)",
	"CELLHIVE_CELL_AGENTS":            "removed: peer discovery uses the nodes/* lease peer_url",
	"CELLHIVE_COMMIT_MODE":            "use CELLHIVE_DURABILITY",
	"CELLHIVE_BUCKET_WAIT":            "removed: bucket writes require local spool fsync or object PUT",
	"CELLHIVE_TOKEN_PEER":             "use CELLHIVE_ROOT_KEY (peer credential is derived)",
	"CELLHIVE_TOKEN_INTERNAL":         "use CELLHIVE_ROOT_KEY (internal credential is derived)",
	"CELLHIVE_TOKEN_DISPATCH":         "use CELLHIVE_ROOT_KEY (dispatch credential is derived)",
	"CELLHIVE_TOKEN_LOG":              "use CELLHIVE_ROOT_KEY (log credential is derived)",
	"CELLHIVE_SCOPE_SECRET":           "use CELLHIVE_ROOT_KEY (scope credential is derived)",
	"CELLHIVE_SECRET_KEY":             "use CELLHIVE_ROOT_KEY (secrets root is derived)",
	"CELLHIVE_DO_TICKET_SECRET":       "use CELLHIVE_ROOT_KEY (do-ticket credential is derived)",
	"CELLHIVE_INTERNAL_TOKEN":         "removed (ADR-075): role credentials are derived from CELLHIVE_ROOT_KEY",
	"CELLHIVE_REQUIRE_SCOPE":          "removed (ADR-075)",
	"CELLHIVE_S3_ACCESS_KEY":          "use AWS_ACCESS_KEY_ID",
	"CELLHIVE_S3_SECRET_KEY":          "use AWS_SECRET_ACCESS_KEY",
	"CELLHIVE_S3_ENDPOINT":            "use AWS_ENDPOINT_URL",
	"CELLHIVE_S3_REGION":              "use AWS_REGION",
	"CELLHIVE_PEER_SPOOL_DIR":         "removed: derived from CELLHIVE_DATA_DIR",
	"CELLHIVE_DO_DISK":                "removed: derived from CELLHIVE_DATA_DIR",
	"CELLHIVE_DO_RUNTIME_DIR":         "use CELLHIVE_RUNTIME_DIR",
	"CELLHIVE_USER_RUNTIME_DATA":      "use CELLHIVE_RUNTIME_DIR",
	"CELLHIVE_DO_LEASE_S":             "use CELLHIVE_DO_LEASE (Go duration)",
	"CELLHIVE_CELL_IDLE_S":            "use CELLHIVE_CELL_IDLE (Go duration)",
	"CELLHIVE_BINDING_CACHE_MS":       "use CELLHIVE_BINDING_CACHE (Go duration)",
	"CELLHIVE_CAPTURE_GROUPCOMMIT_MS": "use CELLHIVE_CAPTURE_GROUPCOMMIT (Go duration)",
	"CELLHIVE_CAPTURE_PIPELINE_MS":    "use CELLHIVE_CAPTURE_PIPELINE (Go duration)",
	"CELLHIVE_PEER_LATENCY_MS":        "use CELLHIVE_PEER_LATENCY (Go duration)",
	"CELLHIVE_NS_RPS":                 "use CELLHIVE_NS_RATE",
	"CELLHIVE_NS_BURST":               "use CELLHIVE_NS_RATE",
	"CELLHIVE_LOG_BUFFER_ENTRIES":     "use CELLHIVE_LOG_BUFFER=<entries>:<workers>",
	"CELLHIVE_LOG_BUFFER_WORKERS":     "use CELLHIVE_LOG_BUFFER=<entries>:<workers>",
	"CELLHIVE_WAKER_TTL":              "removed: derived from the faster of recovery and waker polling",
	"CELLHIVE_DRAIN_WAIT":             "removed: derived from CELLHIVE_DRAIN_TTL",
	"CELLHIVE_USER_RUNTIME_URL":       "removed (ADR-132): the platform does not push edge config",
	"CELLHIVE_ADMIN_HOST":             "removed (ADR-132)",
	"CELLHIVE_ADMIN_BACKEND_URL":      "removed (ADR-132)",
	"CELLHIVE_DOMAIN_VERIFY":          "removed (ADR-133): registration authorizes immediately",
	"CELLHIVE_DNS_RESOLVER":           "removed (ADR-133)",
}

// LegacyEnvWarnings lists set-but-ignored legacy variables, sorted, with the
// replacement to use. Callers log them at startup.
func LegacyEnvWarnings() []string {
	var out []string
	for name, hint := range legacyEnv {
		if strings.TrimSpace(os.Getenv(name)) != "" {
			out = append(out, fmt.Sprintf("%s is set but no longer used: %s", name, hint))
		}
	}
	sort.Strings(out)
	return out
}

// LoadRootKey resolves the platform root key (ADR-150):
//
//	CELLHIVE_ROOT_KEY       inline secret (highest precedence)
//	CELLHIVE_ROOT_KEY_FILE  file holding the secret, e.g. a mounted Docker/K8s
//	                        secret (trimmed; unreadable/empty fails closed)
//	DevRootKey              only when CELLHIVE_ALLOW_INSECURE_DEFAULTS is set
//
// Returning "" makes Validate reject the config unless the dev opt-out is set.
func LoadRootKey() string {
	if v := strings.TrimSpace(os.Getenv("CELLHIVE_ROOT_KEY")); v != "" {
		return v
	}
	if path := strings.TrimSpace(os.Getenv("CELLHIVE_ROOT_KEY_FILE")); path != "" {
		if b, err := os.ReadFile(path); err == nil {
			if v := strings.TrimSpace(string(b)); v != "" {
				return v
			}
		}
	}
	if envBool("CELLHIVE_ALLOW_INSECURE_DEFAULTS", false) {
		return DevRootKey
	}
	return ""
}

// DeriveCredentials expands the root key into independent, domain-separated
// role secrets with HKDF-SHA256. A missing/invalid root yields the zero value.
func DeriveCredentials(root string) Credentials {
	key, ok := decodeRootKey(root)
	if !ok {
		return Credentials{}
	}
	derive := func(label string) string {
		out, err := hkdf.Key(sha256.New, key, nil, "cellhive/"+label, 32)
		if err != nil {
			return ""
		}
		return base64.RawURLEncoding.EncodeToString(out)
	}
	// The control-plane envelope key is decoded by control.ParseRootKey, which
	// accepts standard/URL base64 (padded) or hex, so it must not be RawURL.
	deriveStd := func(label string) string {
		out, err := hkdf.Key(sha256.New, key, nil, "cellhive/"+label, 32)
		if err != nil {
			return ""
		}
		return base64.StdEncoding.EncodeToString(out)
	}
	deriveJWT := func(role string) string {
		out, err := (Config{RootKey: root}).JWTKey("token/" + role)
		if err != nil {
			return ""
		}
		return base64.RawURLEncoding.EncodeToString(out)
	}
	return Credentials{
		Peer:      deriveJWT("peer"),
		Internal:  deriveJWT("internal"),
		Dispatch:  deriveJWT("dispatch"),
		Log:       deriveJWT("log"),
		Admin:     deriveJWT("admin"),
		Scope:     derive("token/scope"),
		Binding:   deriveJWT("scope"),
		DoTicket:  deriveJWT("do-ticket"),
		SecretKey: deriveStd("secrets-root"),
	}
}

// decodeRootKey accepts hex or base64 (std/url, padded or raw), requiring at
// least 16 bytes.
func decodeRootKey(s string) ([]byte, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, false
	}
	if b, err := hex.DecodeString(s); err == nil && len(b) >= 16 {
		return b, true
	}
	for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
		if b, err := enc.DecodeString(s); err == nil && len(b) >= 16 {
			return b, true
		}
	}
	return nil, false
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// FromEnv builds a Config from environment variables with sensible defaults.
func FromEnv() Config {
	dataDir := env("CELLHIVE_DATA_DIR", "./.cellhive/data")
	allowInsecure := envBool("CELLHIVE_ALLOW_INSECURE_DEFAULTS", false)
	// One root secret derives every role credential (ADR-137).
	rootKey := LoadRootKey()
	creds := DeriveCredentials(rootKey)
	wakerInterval := envDuration("CELLHIVE_WAKER_INTERVAL", time.Minute)
	// Recovery renews the shared election every five seconds, even during slow orphan scans.
	wakerTTL := 2 * min(wakerInterval, 5*time.Second)
	drainTTL := envDuration("CELLHIVE_DRAIN_TTL", 30*time.Second)
	logEntries, logWorkers := envPair("CELLHIVE_LOG_BUFFER", 1000, 200)
	nsRPS, nsBurst := envRate("CELLHIVE_NS_RATE", 0, 0)
	s3Endpoint := env("AWS_ENDPOINT_URL", "")
	coord := coordinationFromEnv(env("CELLHIVE_BUCKET", ""), env("CELLHIVE_BUCKET_DIR", "./.cellhive/bucket"), s3Endpoint)
	return Config{
		coordinationError:    coord.coordinationError,
		CoordinationBackend:  coord.CoordinationBackend,
		CoordinationRedisURL: coord.CoordinationRedisURL,
		CoordinationRegion:   coord.CoordinationRegion,
		ScheduleMode:         coord.ScheduleMode,
		ScheduleRedisURL:     coord.ScheduleRedisURL,
		ScheduleRegion:       coord.ScheduleRegion,
		NodeID:               env("CELLHIVE_NODE_ID", "node-1"),
		SessionID:            env("CELLHIVE_SESSION_ID", fmt.Sprintf("%d", time.Now().UnixNano())),
		Advertise:            env("CELLHIVE_ADVERTISE", "127.0.0.1:7001"),
		PeerURL:              env("CELLHIVE_PEER_URL", "http://127.0.0.1:7001"),
		DataDir:              dataDir,
		Durability:           env("CELLHIVE_DURABILITY", "auto"),
		BucketURL:            env("CELLHIVE_BUCKET", ""),
		AuthorityMode:        env("CELLHIVE_AUTHORITY_MODE", ""),
		AuthorityReclaimACK:  env("CELLHIVE_AUTHORITY_RECLAIM_ACK", ""),
		BucketDir:            env("CELLHIVE_BUCKET_DIR", "./.cellhive/bucket"),
		// Object storage credentials follow the AWS SDK names. Path style is on
		// by default for a custom endpoint (MinIO/R2) and off for real AWS S3.
		S3Endpoint:                   s3Endpoint,
		S3Region:                     env("AWS_REGION", "us-east-1"),
		S3AccessKey:                  env("AWS_ACCESS_KEY_ID", ""),
		S3SecretKey:                  env("AWS_SECRET_ACCESS_KEY", ""),
		S3PathStyle:                  envBool("CELLHIVE_S3_PATH_STYLE", s3Endpoint != ""),
		OSSEndpoint:                  env("OSS_ENDPOINT", ""),
		OSSAccessKey:                 env("OSS_ACCESS_KEY_ID", env("AWS_ACCESS_KEY_ID", "")),
		OSSSecretKey:                 env("OSS_ACCESS_KEY_SECRET", env("AWS_SECRET_ACCESS_KEY", "")),
		COSEndpoint:                  env("COS_ENDPOINT", ""),
		COSAccessKey:                 env("COS_SECRET_ID", env("AWS_ACCESS_KEY_ID", "")),
		COSSecretKey:                 env("COS_SECRET_KEY", env("AWS_SECRET_ACCESS_KEY", "")),
		PeerSpoolDir:                 filepath.Join(dataDir, "peer-spool"),
		PeerLatency:                  envDuration("CELLHIVE_PEER_LATENCY", 0),
		PeerPipeline:                 envInt("CELLHIVE_PEER_PIPELINE", 4),
		PeerHedgeMS:                  peerHedgeMS(),
		PeerHedgeMaxMS:               envInt("CELLHIVE_PEER_HEDGE_MAX_MS", 2000),
		OTLPEndpoint:                 env("CELLHIVE_OTLP_ENDPOINT", ""),
		OTLPHeaders:                  envKVs("CELLHIVE_OTLP_HEADERS"),
		TraceSampleRatio:             envFloat("CELLHIVE_TRACES_SAMPLE_RATIO", 0.01),
		ServiceName:                  env("CELLHIVE_SERVICE_NAME", "cellhive-cell-agent"),
		OTLPLogs:                     env("CELLHIVE_OTLP_LOGS", "off"),
		LogRegisterURLs:              splitList(env("CELLHIVE_LOG_REGISTER_URLS", "")),
		LeaseTTL:                     envDuration("CELLHIVE_LEASE_TTL", 10*time.Second),
		HyperdriveMode:               strings.ToLower(strings.TrimSpace(env("CELLHIVE_HYPERDRIVE_MODE", "direct"))),
		HyperdriveProxy:              strings.TrimSpace(env("CELLHIVE_HYPERDRIVE_PROXY", "")),
		HyperdriveDBMode:             strings.ToLower(strings.TrimSpace(env("CELLHIVE_HYPERDRIVE_DB_MODE", "origin"))),
		ProxySQLAdmin:                strings.TrimSpace(env("CELLHIVE_PROXYSQL_ADMIN", "")),
		ProxySQLSave:                 envBool("CELLHIVE_PROXYSQL_SAVE", false),
		HyperdriveManagedUsers:       envBool("CELLHIVE_HYPERDRIVE_MANAGED_USERS", false),
		TimerInterval:                envDuration("CELLHIVE_TIMER_INTERVAL", time.Second),
		DispatchURL:                  env("CELLHIVE_DISPATCH_URL", ""),
		QueueInterval:                envDuration("CELLHIVE_QUEUE_INTERVAL", time.Second),
		QueueBatch:                   envInt("CELLHIVE_QUEUE_BATCH", 0),
		QueueLease:                   envDuration("CELLHIVE_QUEUE_LEASE", 0),
		QueueRetryDelay:              envDuration("CELLHIVE_QUEUE_RETRY_DELAY", 30*time.Second),
		TimerBatch:                   envInt("CELLHIVE_TIMER_BATCH", 256),
		TimerFiredTTL:                envDuration("CELLHIVE_TIMER_FIRED_TTL", 24*time.Hour),
		NSRPS:                        nsRPS,
		NSBurst:                      nsBurst,
		AutoscaleMin:                 envInt("CELLHIVE_AUTOSCALE_MIN", 1),
		AutoscaleMax:                 envInt("CELLHIVE_AUTOSCALE_MAX", 0),
		CellsPerNode:                 envInt("CELLHIVE_CELLS_PER_NODE", 100),
		AutoscaleInterval:            envDuration("CELLHIVE_AUTOSCALE_INTERVAL", 30*time.Second),
		AutoscaleCooldown:            envDuration("CELLHIVE_AUTOSCALE_COOLDOWN", 5*time.Minute),
		WorkflowRetention:            envDuration("CELLHIVE_WORKFLOW_RETENTION", 0),
		LogBufferEntries:             logEntries,
		LogBufferWorkers:             logWorkers,
		CronInterval:                 envDuration("CELLHIVE_CRON_INTERVAL", 30*time.Second),
		DoRuntimes:                   splitList(env("CELLHIVE_DO_RUNTIMES", "")),
		BaseDomain:                   strings.Trim(strings.TrimSpace(env("CELLHIVE_BASE_DOMAIN", "")), "."),
		SandboxRegistryHost:          strings.TrimSpace(env("CELLHIVE_SANDBOX_REGISTRY_HOST", "")),
		SandboxRegistryUpstream:      env("CELLHIVE_SANDBOX_REGISTRY_UPSTREAM_URL", ""),
		SandboxRegistryUntag:         envBool("CELLHIVE_SANDBOX_REGISTRY_UNTAG", false),
		SandboxRegistryPushFile:      env("CELLHIVE_SANDBOX_REGISTRY_PUSH_FILE", ""),
		SandboxPrepareURL:            env("CELLHIVE_SANDBOX_PREPARE_URL", ""),
		SandboxPrepareKey:            env("CELLHIVE_SANDBOX_PREPARE_KEY", ""),
		SandboxPullUsername:          env("CELLHIVE_SANDBOX_REGISTRY_PULL_USERNAME", ""),
		SandboxPullPassword:          env("CELLHIVE_SANDBOX_REGISTRY_PULL_PASSWORD", ""),
		AutoCreateApp:                envBool("CELLHIVE_AUTO_CREATE_APP", true),
		CellWALCheckpointBytes:       int64(envBytes("CELLHIVE_CELL_WAL_CHECKPOINT", 1<<20)),
		AllowInsecureDefaults:        allowInsecure,
		DoEagerRestart:               envBool("CELLHIVE_DO_EAGER_RESTART", false),
		WakeRepairInterval:           envDuration("CELLHIVE_WAKE_REPAIR_INTERVAL", 5*time.Minute),
		WakeRepairBatch:              envInt("CELLHIVE_WAKE_REPAIR_BATCH", 256),
		WakerInterval:                wakerInterval,
		WakerBatch:                   envInt("CELLHIVE_WAKER_BATCH", 256),
		WakerFiredTTL:                envDuration("CELLHIVE_WAKER_FIRED_TTL", 24*time.Hour),
		WakerBackoffMax:              envDuration("CELLHIVE_WAKER_BACKOFF_MAX", time.Minute),
		WakerTTL:                     wakerTTL,
		DrainTTL:                     drainTTL,
		DrainWait:                    drainTTL,
		CompactionTimeout:            envDuration("CELLHIVE_COMPACTION_TIMEOUT", 5*time.Minute),
		CompactionMinSegments:        envInt("CELLHIVE_COMPACTION_MIN_SEGMENTS", 64),
		CompactionMinBytes:           envBytes("CELLHIVE_COMPACTION_MIN_BYTES", 64<<20),
		CompactionMinObjects:         envInt("CELLHIVE_COMPACTION_MIN_OBJECTS", 256),
		PagedRestore:                 envBool("CELLHIVE_PAGED_RESTORE", true),
		PagedMinBytes:                envBytes("CELLHIVE_PAGED_MIN_BYTES", 32<<20),
		PagedHydrateMBPS:             envInt("CELLHIVE_PAGED_HYDRATE_MBPS", 16),
		PagedReadAheadBytes:          envBytes("CELLHIVE_PAGED_READAHEAD_BYTES", 1<<20),
		PagedPrefetchWorkers:         envInt("CELLHIVE_PAGED_PREFETCH_WORKERS", 4),
		BundleGCInterval:             envDuration("CELLHIVE_BUNDLE_GC_INTERVAL", 0),
		BundleGCGrace:                envDuration("CELLHIVE_BUNDLE_GC_GRACE", 24*time.Hour),
		RESTAddr:                     env("CELLHIVE_REST_ADDR", ":7001"),
		AdminAddr:                    env("CELLHIVE_ADMIN_ADDR", ":8082"),
		RootKey:                      rootKey,
		TokenPeer:                    creds.Peer,
		TokenInternal:                creds.Internal,
		TokenDispatch:                creds.Dispatch,
		TokenLog:                     creds.Log,
		AdminToken:                   creds.Admin,
		SecretKey:                    creds.SecretKey,
		ScopeSecret:                  creds.Scope,
		BindingSigningKey:            creds.Binding,
		ImagesVariants:               env("CELLHIVE_IMAGES_VARIANTS", ""),
		ImagesSigningKeys:            strings.FieldsFunc(env("CELLHIVE_IMAGES_SIGNING_KEYS", ""), func(r rune) bool { return r == ',' || r == ' ' }),
		UploadShards:                 envInt("CELLHIVE_UPLOAD_SHARDS", 0),
		UploadInterval:               envDuration("CELLHIVE_UPLOAD_INTERVAL", 30*time.Second),
		D1PITR:                       envBool("CELLHIVE_D1_PITR", true),
		MetricsNSMax:                 envInt("CELLHIVE_METRICS_NS_MAX", 1000),
		BindingCacheTTL:              envDuration("CELLHIVE_BINDING_CACHE", time.Second),
		DoTicketSecret:               creds.DoTicket,
		DOObjectIndex:                envBool("CELLHIVE_DO_OBJECT_INDEX", false),
		RebalanceInterval:            envDuration("CELLHIVE_REBALANCE_INTERVAL", 0),
		RebalanceMaxMove:             envInt("CELLHIVE_REBALANCE_MAX_MOVE", 32),
		PlacementWeight:              envInt("CELLHIVE_PLACEMENT_WEIGHT", 0),
		PlacementAZ:                  env("CELLHIVE_PLACEMENT_AZ", ""),
		MaxOpenCells:                 envInt("CELLHIVE_MAX_OPEN_CELLS", 128),
		HydrateParallel:              envInt("CELLHIVE_HYDRATE_PARALLEL", 2),
		HydrateInteractiveParallel:   envInt("CELLHIVE_HYDRATE_INTERACTIVE", 2),
		HydrateTimeout:               envDuration("CELLHIVE_HYDRATE_TIMEOUT", 30*time.Second),
		RestoreParallel:              envInt("CELLHIVE_RESTORE_PARALLEL", 4),
		CellIdleTTL:                  envDuration("CELLHIVE_CELL_IDLE", 5*time.Minute),
		CellDiskMax:                  envBytes("CELLHIVE_CELL_DISK_MAX", 0),
		CellDiskSweep:                envDuration("CELLHIVE_CELL_DISK_SWEEP", time.Minute),
		DiskHigh:                     envBytes("CELLHIVE_DISK_HIGH", 0),
		ForgetOnLoss:                 envBool("CELLHIVE_FORGET_ON_LOSS", true),
		CaptureGroupCommitWait:       envDuration("CELLHIVE_CAPTURE_GROUPCOMMIT", 0),
		CapturePipelineThreshold:     envDuration("CELLHIVE_CAPTURE_PIPELINE", 0),
		CaptureSnapshotMaxBytes:      int64(envBytes("CELLHIVE_CAPTURE_SNAPSHOT_MAX", 8<<30)),
		CaptureEpochSnapshotMaxBytes: int64(envBytes("CELLHIVE_EPOCH_SNAPSHOT_MAX", 1<<30)),
		CaptureL9OnEvict:             envBool("CELLHIVE_L9_ON_EVICT", true),
		EpochGCInterval:              envDuration("CELLHIVE_EPOCH_GC_INTERVAL", time.Hour),
		EpochGCInitial:               envDuration("CELLHIVE_EPOCH_GC_INITIAL", time.Minute),
		EpochGCKeepPrevious:          envInt("CELLHIVE_EPOCH_GC_KEEP", 1),
		CaptureSnapshotPartBytes:     envInt("CELLHIVE_CAPTURE_SNAPSHOT_PART", 0),
		AuditRetention:               envDuration("CELLHIVE_AUDIT_RETENTION", 720*time.Hour),
	}
}

func splitList(s string) []string {
	var out []string
	for _, v := range strings.Split(s, ",") {
		if v = strings.TrimSpace(v); v != "" {
			out = append(out, v)
		}
	}
	return out
}

// peerHedgeMS parses CELLHIVE_PEER_HEDGE_MS following celld's
// CELLD_LOG_HEDGE_MS: unset/"adaptive"/"auto" = -1 (adaptive default), "0" =
// single copy (no hedge copy), otherwise a non-negative fixed delay. Invalid
// values fall back to the adaptive default.
func peerHedgeMS() int {
	v := strings.TrimSpace(os.Getenv("CELLHIVE_PEER_HEDGE_MS"))
	if v == "" || v == "adaptive" || v == "auto" {
		return -1
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		return -1
	}
	return n
}

// envFloat parses a float with a default.
func envFloat(key string, def float64) float64 {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	}
	return def
}

// envKVs parses "k=v,k2=v2" into a map (used for OTLP export headers).
func envKVs(key string) map[string]string {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return nil
	}
	out := map[string]string{}
	for _, pair := range strings.Split(v, ",") {
		k, val, ok := strings.Cut(strings.TrimSpace(pair), "=")
		if !ok || strings.TrimSpace(k) == "" {
			continue
		}
		out[strings.TrimSpace(k)] = strings.TrimSpace(val)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func envDuration(key string, def time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}

// envBytes parses a byte size: a plain integer (bytes) or a human suffix such as
// 512MB, 2GiB, 1g. KB/MB/GB are decimal (1000-based), KiB/MiB/GiB are binary.
// Invalid values fall back to def, like the other env helpers.
func envBytes(key string, def int64) int64 {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	if n, err := strconv.ParseInt(v, 10, 64); err == nil {
		return n
	}
	lower := strings.ToLower(v)
	// Longest suffix first, so "kib" wins over "b"/"k" regardless of order.
	suffixes := []struct {
		s string
		m int64
	}{
		{"kib", 1 << 10}, {"mib", 1 << 20}, {"gib", 1 << 30}, {"tib", 1 << 40},
		{"kb", 1000}, {"mb", 1000 * 1000}, {"gb", 1000 * 1000 * 1000}, {"tb", 1e12},
		{"k", 1 << 10}, {"m", 1 << 20}, {"g", 1 << 30}, {"t", 1 << 40},
		{"b", 1},
	}
	mult := int64(0)
	for _, sfx := range suffixes {
		if strings.HasSuffix(lower, sfx.s) {
			mult = sfx.m
			lower = strings.TrimSuffix(lower, sfx.s)
			break
		}
	}
	if mult == 0 {
		return def
	}
	n, err := strconv.ParseFloat(strings.TrimSpace(lower), 64)
	if err != nil || n < 0 {
		return def
	}
	return int64(n * float64(mult))
}

func envBool(key string, def bool) bool {
	if v := os.Getenv(key); v != "" {
		return v == "true" || v == "1"
	}
	return def
}

// envPair parses "a:b" into two ints (e.g. CELLHIVE_LOG_BUFFER=1000:200); a
// bare "a" uses defB for the second value. Invalid input falls back to defaults.
func envPair(key string, defA, defB int) (int, int) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return defA, defB
	}
	a, b, found := strings.Cut(v, ":")
	ai, err := strconv.Atoi(strings.TrimSpace(a))
	if err != nil || ai < 0 {
		return defA, defB
	}
	if !found {
		return ai, defB
	}
	bi, err := strconv.Atoi(strings.TrimSpace(b))
	if err != nil || bi < 0 {
		return ai, ai
	}
	return ai, bi
}

// envRate parses "rps" or "rps/burst" (CELLHIVE_NS_RATE); a bare rate uses the
// rate as its own burst. Invalid input falls back to the defaults.
func envRate(key string, defRPS, defBurst float64) (float64, float64) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return defRPS, defBurst
	}
	rps, burst, found := strings.Cut(v, "/")
	r, err := strconv.ParseFloat(strings.TrimSpace(rps), 64)
	if err != nil || r < 0 {
		return defRPS, defBurst
	}
	if !found {
		return r, r
	}
	b, err := strconv.ParseFloat(strings.TrimSpace(burst), 64)
	if err != nil || b < 0 {
		return r, r
	}
	return r, b
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

// ValidateStorageAuthority checks the bucket and coordination options used by offline readers.
func (c Config) ValidateStorageAuthority() error {
	if c.coordinationError != nil {
		return c.coordinationError
	}
	switch c.CoordinationBackend {
	case "", "object":
	case "redis":
		if c.CoordinationRedisURL == "" || c.CoordinationRegion == "" || strings.ContainsAny(c.CoordinationRegion, "{}\x00\r\n") {
			return fmt.Errorf("redis coordination requires a valid URL and derived bucket namespace")
		}
	default:
		return fmt.Errorf("invalid CELLHIVE_COORDINATION_BACKEND %q", c.CoordinationBackend)
	}

	switch c.ScheduleMode {
	case "", "cluster":
	case "shared":
		if c.ScheduleRedisURL == "" || c.ScheduleRegion == "" || strings.ContainsAny(c.ScheduleRegion, "{}") {
			return fmt.Errorf("shared scheduling requires the Redis coordination URL and namespace")
		}
	default:
		return fmt.Errorf("invalid CELLHIVE_SCHEDULE_MODE %q", c.ScheduleMode)
	}
	switch c.AuthorityMode {
	case "", "legacy":
	case "validate", "reclaim":
		if !strings.HasPrefix(c.BucketURL, "cos://") && !strings.HasPrefix(c.BucketURL, "oss://") {
			return fmt.Errorf("authority mode requires COS/OSS")
		}
		if c.AuthorityMode == "reclaim" && c.AuthorityReclaimACK != "all-readers-validated" {
			return fmt.Errorf("reclaim requires CELLHIVE_AUTHORITY_RECLAIM_ACK=all-readers-validated after every bucket participant uses validated reads")
		}
	default:
		return fmt.Errorf("invalid CELLHIVE_AUTHORITY_MODE %q", c.AuthorityMode)
	}

	return nil
}

// Validate checks required fields.
func (c Config) Validate() error {
	if _, err := imageformat.ParseVariants(c.ImagesVariants); err != nil {
		return fmt.Errorf("CELLHIVE_IMAGES_VARIANTS: %w", err)
	}
	for _, name := range c.ImagesSigningKeys {
		if !imageformat.ValidImageName(name) {
			return fmt.Errorf("CELLHIVE_IMAGES_SIGNING_KEYS has an invalid key name")
		}
	}

	if err := c.ValidateStorageAuthority(); err != nil {
		return err
	}

	if c.NodeID == "" {
		return fmt.Errorf("node id is required")
	}
	if c.BucketDir == "" {
		return fmt.Errorf("bucket dir is required")
	}
	if c.LeaseTTL <= 0 {
		return fmt.Errorf("lease ttl must be positive")
	}
	switch c.HyperdriveMode {
	case "", "direct":
	case "proxy":
		if c.HyperdriveProxy == "" {
			return fmt.Errorf("CELLHIVE_HYPERDRIVE_MODE=%s requires CELLHIVE_HYPERDRIVE_PROXY (host:port or scheme://host:port[,scheme://host:port])", c.HyperdriveMode)
		}
	default:
		return fmt.Errorf("CELLHIVE_HYPERDRIVE_MODE must be direct or proxy (got %q)", c.HyperdriveMode)
	}
	switch c.HyperdriveDBMode {
	case "", "origin":
	case "binding":
	default:
		return fmt.Errorf("CELLHIVE_HYPERDRIVE_DB_MODE must be origin or binding (got %q)", c.HyperdriveDBMode)
	}
	switch c.Durability {
	case "auto", "fleet", "bucket":
	default:
		return fmt.Errorf("durability must be auto, fleet, or bucket (got %q)", c.Durability)
	}
	switch strings.ToLower(strings.TrimSpace(c.OTLPLogs)) {
	case "", "off", "tail", "all":
	default:
		return fmt.Errorf("CELLHIVE_OTLP_LOGS must be off, tail, or all (got %q)", c.OTLPLogs)
	}
	if !c.AllowInsecureDefaults {
		if c.RootKey == "" {
			return fmt.Errorf("CELLHIVE_ROOT_KEY is required (base64/hex, >=16 bytes); role credentials are derived from it (ADR-137)")
		}
		if c.RootKey == DevRootKey {
			return fmt.Errorf("refusing the development root key; set a real CELLHIVE_ROOT_KEY or CELLHIVE_ALLOW_INSECURE_DEFAULTS=1 for local use")
		}
		for _, t := range []struct{ name, val string }{
			{"derived admin token", c.AdminToken},
			{"derived internal token", c.TokenInternal},
			{"derived peer token", c.TokenPeer},
			{"derived dispatch token", c.TokenDispatch},
			{"derived log token", c.TokenLog},
			{"derived scope secret", c.ScopeSecret},
			{"derived binding JWT signing key", c.BindingSigningKey},
			{"derived DO ticket JWT signing key", c.DoTicketSecret},
		} {
			if t.val == "" {
				return fmt.Errorf("CELLHIVE_ROOT_KEY produced an empty %s", t.name)
			}
		}
	}
	return nil
}
