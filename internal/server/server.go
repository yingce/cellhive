// Package server exposes the cell-agent HTTP surface (P0 skeleton).
package server

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"cellhive/internal/admission"
	"cellhive/internal/auth"
	"cellhive/internal/autoscaler"
	"cellhive/internal/bucket"
	"cellhive/internal/cell"
	"cellhive/internal/cellcapture"
	"cellhive/internal/cellstore"
	"cellhive/internal/compaction"
	"cellhive/internal/config"
	"cellhive/internal/control"
	"cellhive/internal/d1"
	"cellhive/internal/lease"
	"cellhive/internal/logbuf"
	"cellhive/internal/ltx"
	"cellhive/internal/nodelog"
	"cellhive/internal/objectstore"
	"cellhive/internal/owner"
	"cellhive/internal/ownerclient"
	"cellhive/internal/pagedvfs"
	"cellhive/internal/peer"
	"cellhive/internal/proxysql"
	"cellhive/internal/queue"
	"cellhive/internal/r2"
	"cellhive/internal/recovery"
	"cellhive/internal/replica"
	"cellhive/internal/restore"
	"cellhive/internal/scopedtoken"
	"cellhive/internal/telemetry"
	"cellhive/internal/timer"
	"cellhive/internal/upload"
	"cellhive/internal/vectorize"
	"cellhive/internal/workflow"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// maxSegmentBytes caps an uploaded replication segment.
const maxSegmentBytes = 64 << 20

// maxBatchBytes caps a framed peer-append batch body.
const maxBatchBytes = 64 << 20

// maxCommitJSONBytes accommodates a max-size LTX segment after base64 plus
// JSON envelope overhead. Other JSON endpoints retain the 1 MiB default.
const maxCommitJSONBytes = ((maxSegmentBytes + 2) / 3 * 4) + (1 << 20)

// Deps are the Server's dependencies.
type Deps struct {
	PITRSync           func(context.Context, cell.Scope) error
	ProjectMaintenance func(kind string, at time.Time)
	CronNudge          func()
	ScheduleAcquire    func(context.Context, cell.Scope) (bool, error)

	Cfg             config.Config
	Bucket          bucket.Bucket
	Lease           *lease.Manager
	Owner           *owner.Manager
	Replica         *replica.Manager
	Spool           *peer.Spool
	PeerMgr         *peer.Manager
	PeerTargets     *peer.Targets
	StartupListener *StartupListener
	// PeerShipper group-commits fleet commits into framed batches (fleet log
	// group commit); falls back to PeerMgr per-segment replication if nil.
	PeerShipper *peer.ShipBatcher
	NodeLog     *nodelog.Manager
	Recovery    *recovery.Manager
	Uploader    *upload.Batcher
	// PeerUploader group-commits replicated segments into the follower spool so
	// a whole batch pays one fsync (fleet ack path).
	PeerUploader *upload.Batcher
	Store        *cellstore.Store
	Log          *slog.Logger

	// ForwardClient forwards a request to the scope owner when this node is not
	// the owner (ADR-003). Nil uses a default client.
	ForwardClient *http.Client

	// Control backs the control-plane endpoints (admin :8082 writes; internal
	// :7001 routing-projection read).
	Control *control.Store
	// D1/R2/Queue/Workflows back the tenant binding data endpoints (docs/bindings.md).
	D1              *d1.Store
	R2              *r2.Store
	Queue           *queue.Store
	QueueNudge      func(ns, name string)
	QueueLocalNudge func(ns, name string)
	Workflows       *workflow.Store
	// Vectorize backs the Cloudflare-compatible vector index binding (ADR-158).
	Vectorize *vectorize.Store
	// DispatchWorkflow runs (or resumes) a workflow instance; set by cell-agent.
	DispatchWorkflow func(ctx context.Context, ns, name, id, runToken string) error
	// Logs is the bounded per-worker log buffer backing `cellhive tail`.
	Logs *logbuf.Buffer
	// Capture wires cellstore-backed cells into the replication chain (nil =
	// no capture; KV/D1 writes stay local). See internal/cellcapture.
	Capture *cellcapture.Manager
	// Overloaded, when set, reports local capacity pressure (e.g. disk above the
	// high watermark). While true the node reports not-ready and refuses to claim
	// new cells, so peers take the work instead (ADR-123).
	Overloaded func() bool
	// Admission enforces per-namespace write-rate limits (ADR-035). Nil disables.
	Admission *admission.Limiter
	// Advisor computes a capacity recommendation from node leases (roadmap P4).
	Advisor *autoscaler.Advisor
	// Timers/OpenTimer back the unified timer endpoint: producers upsert a due
	// timer into its owning cell and register the scope for local dispatch.
	Timers    *timer.Registry
	OpenTimer func(ctx context.Context, sc cell.Scope) (*timer.Store, error)
}

// Server wires the HTTP surface for a cell-agent node.
type Server struct {
	scheduleOutboxActive  atomic.Bool
	scheduleOutboxMu      sync.Mutex
	scheduleOutboxPending map[string]cell.Scope

	Deps
	doPointers              sync.Map // capture scope -> persisted doRecoveryPointer
	resourceRep             *replica.Manager
	resourceCleanupWake     chan struct{}
	resourceCleanupMu       sync.Mutex
	resourceCleanupPrunedAt time.Time
	retirementAfter         string
	retirementPendingAfter  string
	retirementRescanAt      time.Time
	localRetirementAfter    string

	// timerRegPending dedupes asynchronous pending-timer registration for a
	// scope. A claim must not block the data plane on a cold timer-cell hydrate.
	timerRegMu      sync.Mutex
	timerRegPending map[string]bool
	timerRegWG      sync.WaitGroup
	// A KV cell can receive overlapping puts and expiry dispatches. Reconcile
	// its durable timer in one order so a stale, later deadline cannot replace
	// a newly published earlier one. Stripes bound the lock memory cost.
	kvExpiryMu [64]sync.Mutex

	requests atomic.Uint64
	claims   atomic.Uint64
	appends  atomic.Uint64
	segments atomic.Uint64

	// The route table is static; build it once. The Cloudflare-compatible
	// bridge calls Handler() per request, so rebuilding ~230 routes there is
	// pure per-call overhead.
	handlerOnce   sync.Once
	handler       http.Handler
	handlerBuilds atomic.Int32 // test-visible build count; mux is built once
	adminOnce     sync.Once
	adminHandler  http.Handler
	adminBuilds   atomic.Int32

	sandboxPreflight sandboxPreflightCache

	// Observability (ADR-165).
	proofByNS            sync.Map // ns -> *proofHist (ADR-179)
	ensureByNS           sync.Map // ns -> *proofHist for capture.Ensure (ADR-272)
	ensureModes          sync.Map // "ns|mode" -> *atomic.Int64 (ADR-272)
	bindingCalls         sync.Map // "ns|kind|outcome" -> *atomic.Int64 (ADR-179)
	nsMu                 sync.Mutex
	nsSeen               map[string]struct{} // bounded ns label values (ADR-179)
	projRev              atomic.Int64
	peerRecvBytes        atomic.Int64
	peerCapacityRejects  atomic.Uint64
	peerCapacityWarnedAt atomic.Int64
	logFanMu             sync.Mutex
	logFan               map[string]time.Time // ns/worker -> last peer fan-out
	runtimeLogMu         sync.Mutex
	runtimeLogs          map[string]*runtimeLogSource // registered workerd service URLs
	importMu             sync.Mutex
	d1Imports            map[string]*cloudflareD1Import
	exportMu             sync.Mutex
	d1Exports            map[string]*cloudflareD1Export
	commits              atomic.Uint64
	commitModes          sync.Map // mode -> *atomic.Uint64
	followerCount        atomic.Int64
	readyFlag            atomic.Bool

	// ProxySQL reconciles Hyperdrive origins when CELLHIVE_PROXYSQL_ADMIN is set.
	ProxySQL *proxysql.Sync

	proxyHealthMu      sync.RWMutex
	proxyHealth        map[string]bool // scheme|host -> last TCP probe result
	proxyHealthChecked bool

	sessionMu        sync.Mutex
	sessionOpening   chan struct{}
	sessionOpen      bool
	sessionFollowers []string
	sessionRefs      map[cell.PeerIdentity]bool
	draining         atomic.Bool

	// ordered serializes pipelined commit frame writes per scope so the SQL
	// capture can keep several LTX chunks in flight without reordering.
	ordered *orderedDispatcher

	// bindMu guards bindCache: scoped-token binding declarations, cached so a
	// hot write does not read the control cell on every request.
	bindMu      sync.Mutex
	bindCache   map[string]bindingEntry
	bindRev     uint64
	bindFlights map[string]*bindingFlight

	// vectorizeMu guards vectorizeCfg: index configs (dimensions + metric) cached
	// so insert/query do not read the control cell on every request.
	vectorizeMu  sync.Mutex
	vectorizeCfg map[string]vectorizeConfigEntry

	// doOwnerMu guards doOwner: a per-shard Durable Object owner hint learned
	// from a do-runtime response, so repeat invokes skip the sharding hop.
	doOwnerMu sync.Mutex
	doOwner   map[string]doOwnerHint

	// projMu guards the cached routing projection (ADR-115/117). The cache is
	// rebuilt when the control store's revision changes; projectionTTL bounds how
	// long a node may serve a projection built from another node's copy.
	projMu            sync.Mutex
	projCache         *control.Projection
	projBuiltRev      int64
	projAt            time.Time
	projBuilding      chan struct{} // non-nil while one rebuild is in flight
	controlReaderOnce sync.Once
	controlReader     *ControlReader
}

type bindingEntry struct {
	ok  bool
	id  string
	exp time.Time
}

// New builds a Server.
func New(d Deps) *Server {
	s := &Server{Deps: d, resourceCleanupWake: make(chan struct{}, 1), ordered: newOrderedDispatcher()}
	if d.Cfg.ProxySQLAdmin != "" {
		ps, err := proxysql.New(d.Cfg.ProxySQLAdmin, d.Cfg.ProxySQLSave)
		if err != nil {
			if d.Log != nil {
				d.Log.Warn("proxysql disabled: admin connection failed", "err", err)
			}
		} else {
			s.ProxySQL = ps
		}
	}
	s.resourceRep = d.Replica
	if s.resourceRep == nil && d.Bucket != nil {
		s.resourceRep = replica.New(d.Bucket)
	}
	s.configureQueueStore(s.Queue)
	if d.Control != nil {
		d.Control.BeforeResourceRevoked = func(ctx context.Context, ns string) error {
			// Ensure capture also for direct control-store callers. A restarted capture
			// snapshots the already committed intent; active capture proves its txid.
			return s.capturedWrite(ctx, control.ScopeFor(ns), func() error { return nil })
		}
	}
	if d.Control != nil && d.Bucket != nil {
		d.Control.OnResourceRevoked = s.revokeResource
		d.Control.ResourceGeneration = s.resourceReplica().ResourceGeneration
	}
	return s
}

// SetReady marks the node ready.
func (s *Server) SetReady(v bool) { s.readyFlag.Store(v) }

// Handler returns the cached HTTP mux.
func (s *Server) Handler() http.Handler {
	s.handlerOnce.Do(func() { s.handler = s.buildHandler() })
	return s.handler
}

func (s *Server) buildHandler() http.Handler {
	s.handlerBuilds.Add(1)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /readyz", s.handleReady)
	// Private observability scrape retains its network-isolated ADR-178 contract.
	// Public namespace metrics are separately authenticated on the admin listener.
	mux.HandleFunc("GET /metrics", s.handleMetrics)
	mux.HandleFunc("GET /v1/diagnose", s.auth(s.handleDiagnose))
	mux.HandleFunc("POST /v1/internal/telemetry/spans", s.auth(s.handleTelemetrySpans))
	mux.HandleFunc("POST /v1/internal/request-log", s.auth(s.handleRequestLog))
	if s.Cfg.ScheduleMode == "shared" {
		mux.HandleFunc("POST /v1/internal/schedule/hint", s.auth(s.handleScheduleHint))
	}
	mux.HandleFunc("POST /v1/internal/resource/cleanup-data", s.auth(s.handleResourceCleanupData))
	mux.HandleFunc("POST /v1/internal/resource/cleanup-validate", s.auth(s.handleResourceCleanupValidate))
	mux.HandleFunc("POST /v1/internal/control/read", s.auth(s.handleControlRead))
	mux.HandleFunc("POST /v1/internal/resource/retirement-prepare", s.auth(s.handleResourceRetirementPrepare))
	mux.HandleFunc("POST /v1/internal/queue/remove-source", s.auth(s.handleQueueRemoveSource))
	mux.HandleFunc("GET /v1/control/resource/cleanup", s.auth(s.handleResourceCleanupStatus))
	mux.HandleFunc("POST /v1/control/resource/cleanup/retry", s.auth(s.handleResourceCleanupRetry))
	mux.HandleFunc("GET /v1/control/queue/dlq/messages", s.auth(s.handleControlQueueDLQPreview))
	mux.HandleFunc("POST /v1/control/queue/dlq/ack", s.auth(s.handleControlQueueDLQAck))
	mux.HandleFunc("GET /v1/internal/resolve", s.auth(s.handleResolve))
	mux.HandleFunc("POST /v1/internal/claim", s.auth(s.handleClaim))
	mux.HandleFunc("POST /v1/internal/renew", s.auth(s.handleRenew))
	mux.HandleFunc("POST /v1/internal/release", s.auth(s.handleRelease))
	mux.HandleFunc("POST /v1/do/invoke", s.scopeAuth("do")(s.admit(s.handleDOProxy)))
	mux.HandleFunc("GET /v1/do/connect", s.scopeAuth("do")(s.handleDOConnectLookup))
	mux.HandleFunc("GET /v1/internal/do/objects", s.auth(s.handleDOObjects))
	mux.HandleFunc("POST /v1/internal/do/objects", s.auth(s.handleDOObjectIndex))
	mux.HandleFunc("DELETE /v1/internal/do/objects", s.auth(s.handleDOObjectIndex))
	// Binding spec for loaded workers (env injection). The do-runtime calls the
	// /do/ path; queue/scheduled/workflow dispatch loads call the /worker/ path
	// (ADR-128). Both accept an optional version pin.
	mux.HandleFunc("GET /v1/internal/do/bindings", s.auth(s.handleInternalBindings))
	mux.HandleFunc("GET /v1/internal/worker/bindings", s.auth(s.handleInternalBindings))
	// Hyperdrive origin connection string (sealed as a resource config, ADR-129).
	mux.HandleFunc("GET /v1/internal/hyperdrive", s.auth(s.handleInternalHyperdrive))
	mux.HandleFunc("POST /v1/internal/do/claim", s.auth(s.handleDOClaim))
	mux.HandleFunc("POST /v1/internal/do/recover-scope", s.auth(s.handleDORecoverScope))
	mux.HandleFunc("POST /v1/internal/do/alarm/upsert", s.auth(s.handleDOAlarmUpsert))
	mux.HandleFunc("POST /v1/internal/do/renew", s.auth(s.handleDORenew))
	mux.HandleFunc("POST /v1/internal/do/release", s.auth(s.handleDORelease))
	mux.HandleFunc("POST /v1/internal/append", s.auth(s.handleAppend))
	mux.HandleFunc("GET /v1/internal/segments", s.auth(s.handleListSegments))
	mux.HandleFunc("GET /v1/internal/segment", s.auth(s.handleReadSegment))
	mux.HandleFunc("GET /v1/internal/blob", s.auth(s.handleGetBlob))
	mux.HandleFunc("PUT /v1/internal/blob", s.auth(s.handlePutBlob))
	mux.HandleFunc("POST /v1/internal/commit", s.auth(s.handleCommit))
	mux.HandleFunc("POST /v1/internal/commit_binary", s.auth(s.handleCommitBinary))
	mux.HandleFunc("POST /v1/peer/append", s.roleAuth("peer")(s.handlePeerAppend))
	mux.HandleFunc("POST /v1/peer/append_batch", s.roleAuth("peer")(s.handlePeerAppendBatch))
	mux.HandleFunc("POST /v1/peer/prepare", s.roleAuth("peer")(s.handlePeerPrepare))
	mux.HandleFunc("POST /v1/peer/seal", s.roleAuth("peer")(s.handlePeerSeal))
	mux.HandleFunc("GET /v1/peer/head", s.roleAuth("peer")(s.handlePeerHead))
	mux.HandleFunc("GET /v1/peer/tail", s.roleAuth("peer")(s.handlePeerTail))
	mux.HandleFunc("GET /v1/peer/tail_open", s.roleAuth("peer")(s.handlePeerTailOpen))
	mux.HandleFunc("DELETE /v1/peer/session", s.roleAuth("peer")(s.handlePeerSessionDelete))
	mux.HandleFunc("POST /v1/peer/stream", s.roleAuth("peer")(s.handlePeerStream))
	mux.HandleFunc("GET /v1/peer/held", s.roleAuth("peer")(s.handlePeerHeld))
	mux.HandleFunc("POST /v1/kv/put", s.scopeAuth("kv")(s.admit(s.handleKVPut)))
	mux.HandleFunc("POST /v1/kv/incr", s.scopeAuth("kv")(s.admit(s.handleKVIncr)))
	mux.HandleFunc("POST /v1/internal/logs", s.roleAuth("log")(s.handleLogIngest))
	mux.HandleFunc("POST /v1/internal/logs/runtime", s.auth(s.handleRuntimeLogRegister))
	mux.HandleFunc("GET /v1/internal/logs/events", s.roleAuth("peer")(s.handlePeerLogEvents))
	mux.HandleFunc("POST /v1/internal/logs/subscribe", s.auth(s.handleLogSubscribeInternal))
	mux.HandleFunc("GET /v1/internal/log-capture", s.auth(s.handleLogCapture))
	mux.HandleFunc("POST /v1/internal/timer/upsert", s.auth(s.handleTimerUpsert))
	mux.HandleFunc("POST /v1/internal/kv/expire", s.auth(s.handleKVExpire))
	mux.HandleFunc("GET /v1/control/routes", s.auth(s.handleControlRoutes))
	// Control-plane writes are also served here (internal token) so a non-owner
	// node can forward them to the owner (ADR-118). Operator-facing auth stays on
	// the admin listener, which delegates to the same handlers.
	mux.HandleFunc("POST /v1/control/app", s.auth(s.handleControlApp))
	mux.HandleFunc("POST /v1/control/resource", s.auth(s.handleControlResource))
	mux.HandleFunc("POST /v1/control/deploy", s.auth(s.handleControlDeploy))
	mux.HandleFunc("POST /v1/control/promote", s.auth(s.handleControlPromote))
	mux.HandleFunc("POST /v1/control/rollback", s.auth(s.handleControlRollback))
	mux.HandleFunc("POST /v1/control/route", s.auth(s.handleControlRoutePut))
	mux.HandleFunc("POST /v1/control/domain", s.auth(s.handleControlDomainAdd))
	mux.HandleFunc("GET /v1/control/domains", s.auth(s.handleControlDomainList))
	mux.HandleFunc("DELETE /v1/control/domain", s.auth(s.handleControlDomainDelete))
	mux.HandleFunc("DELETE /v1/control/route", s.auth(s.handleControlRouteDelete))
	mux.HandleFunc("POST /v1/control/secret", s.auth(s.handleControlSecretPut))
	mux.HandleFunc("PATCH /v1/control/secrets/bulk", s.auth(s.handleControlSecretsBulk))
	mux.HandleFunc("DELETE /v1/control/app", s.auth(s.handleControlAppDelete))
	mux.HandleFunc("DELETE /v1/control/worker", s.auth(s.handleControlWorkerDelete))
	mux.HandleFunc("POST /v1/control/gc/bundles", s.auth(s.handleBundleGC))
	mux.HandleFunc("POST /v1/control/gc/assets", s.auth(s.handleAssetGC))
	mux.HandleFunc("POST /v1/control/assets/seal", s.auth(s.handleAssetSeal))
	mux.HandleFunc("GET /v1/control/reclamation", s.auth(s.handleReclamationStatus))
	mux.HandleFunc("GET /v1/control/host", s.auth(s.handleControlHost))
	mux.HandleFunc("GET /v1/control/worker", s.auth(s.handleControlWorker))
	mux.HandleFunc("GET /v1/control/binding", s.auth(s.handleControlBinding))
	// Admin reads are mirrored here so a non-owner node can forward them to the
	// control-cell owner (ADR-118 applies to reads too). The owner serves them
	// under the internal token, which is the trusted plane.
	mux.HandleFunc("GET /v1/control/apps", s.auth(s.handleControlApps))
	mux.HandleFunc("GET /v1/control/resources", s.auth(s.handleControlResources))
	mux.HandleFunc("GET /v1/control/releases", s.auth(s.handleControlReleases))
	mux.HandleFunc("GET /v1/control/audit", s.auth(s.handleControlAudit))
	mux.HandleFunc("GET /v1/control/secret", s.auth(s.handleControlSecretGet))
	mux.HandleFunc("GET /v1/control/status", s.auth(s.handleControlStatus))
	mux.HandleFunc("GET /v1/internal/bundle", s.auth(s.handleBundleGet))
	mux.HandleFunc("GET /v1/internal/bundle-url", s.auth(s.handleBundleURL))
	mux.HandleFunc("/v1/internal/images/hosted/{operation}", s.auth(s.handleHostedImages))
	mux.HandleFunc("GET /v1/internal/asset", s.auth(s.handleAssetGet))
	mux.HandleFunc("GET /v1/internal/asset-url", s.auth(s.handleAssetURL))
	mux.HandleFunc("GET /v1/kv/get", s.scopeAuth("kv")(s.handleKVGet))
	mux.HandleFunc("POST /v1/kv/get-batch", s.scopeAuth("kv")(s.handleKVGetBatch))
	mux.HandleFunc("POST /v1/d1/query", s.scopeAuth("d1")(s.admit(s.handleD1Query)))
	mux.HandleFunc("POST /v1/d1/exec", s.scopeAuth("d1")(s.admit(s.handleD1Exec)))
	mux.HandleFunc("POST /v1/d1/batch", s.scopeAuth("d1")(s.admit(s.handleD1Batch)))
	mux.HandleFunc("GET /v1/d1/migrations", s.scopeAuth("d1")(s.handleD1MigrationsList))
	mux.HandleFunc("POST /v1/d1/migrations", s.scopeAuth("d1")(s.admit(s.handleD1MigrationsApply)))
	mux.HandleFunc("POST /v1/d1/import", s.scopeAuth("d1")(s.admit(s.handleD1Import)))
	mux.HandleFunc("GET /v1/d1/export", s.scopeAuth("d1")(s.handleD1Export))
	mux.HandleFunc("GET /v1/d1/dump", s.scopeAuth("d1")(s.handleD1Dump))
	mux.HandleFunc("PUT /v1/r2/object", s.scopeAuth("r2")(s.admit(s.handleR2Put)))
	mux.HandleFunc("GET /v1/r2/object", s.scopeAuth("r2")(s.handleR2Get))
	mux.HandleFunc("GET /v1/r2/presign", s.scopeAuth("r2")(s.handleR2Presign))
	mux.HandleFunc("DELETE /v1/r2/object", s.scopeAuth("r2")(s.admit(s.handleR2Delete)))
	mux.HandleFunc("GET /v1/r2/list", s.scopeAuth("r2")(s.handleR2List))
	mux.HandleFunc("POST /v1/r2/multipart/create", s.scopeAuth("r2")(s.admit(s.handleR2MultipartCreate)))
	mux.HandleFunc("PUT /v1/r2/multipart/part", s.scopeAuth("r2")(s.admit(s.handleR2MultipartPart)))
	mux.HandleFunc("POST /v1/r2/multipart/complete", s.scopeAuth("r2")(s.admit(s.handleR2MultipartComplete)))
	mux.HandleFunc("DELETE /v1/r2/multipart", s.scopeAuth("r2")(s.admit(s.handleR2MultipartAbort)))
	mux.HandleFunc("POST /v1/workflow/create", s.scopeAuth("workflow")(s.admit(s.handleWorkflowCreate)))
	mux.HandleFunc("POST /v1/workflow/create-batch", s.scopeAuth("workflow")(s.admit(s.handleWorkflowCreateBatch)))
	mux.HandleFunc("GET /v1/workflow/get", s.scopeAuth("workflow")(s.handleWorkflowGet))
	mux.HandleFunc("POST /v1/workflow/event", s.scopeAuth("workflow")(s.admit(s.handleWorkflowEvent)))
	mux.HandleFunc("POST /v1/workflow/pause", s.scopeAuth("workflow")(s.admit(s.handleWorkflowLifecycle("pause"))))
	mux.HandleFunc("POST /v1/workflow/resume", s.scopeAuth("workflow")(s.admit(s.handleWorkflowLifecycle("resume"))))
	mux.HandleFunc("POST /v1/workflow/terminate", s.scopeAuth("workflow")(s.admit(s.handleWorkflowLifecycle("terminate"))))
	mux.HandleFunc("POST /v1/workflow/restart", s.scopeAuth("workflow")(s.admit(s.handleWorkflowLifecycle("restart"))))
	mux.HandleFunc("GET /v1/workflow/list", s.scopeAuth("workflow")(s.handleWorkflowList))
	mux.HandleFunc("POST /v1/workflow/delete", s.scopeAuth("workflow")(s.admit(s.handleWorkflowDelete)))
	mux.HandleFunc("GET /v1/internal/workflow/state", s.auth(s.pinNSMW(s.handleWorkflowState)))
	mux.HandleFunc("GET /v1/internal/workflow/attempt", s.auth(s.pinNSMW(s.handleWorkflowAttempt)))
	mux.HandleFunc("PUT /v1/internal/workflow/attempt", s.auth(s.pinNSMW(s.handleWorkflowAttempt)))
	mux.HandleFunc("DELETE /v1/internal/workflow/attempt", s.auth(s.pinNSMW(s.handleWorkflowAttempt)))
	mux.HandleFunc("GET /v1/internal/workflow/step", s.auth(s.pinNSMW(s.handleWorkflowStepGet)))
	mux.HandleFunc("PUT /v1/internal/workflow/step", s.auth(s.pinNSMW(s.handleWorkflowStepPut)))
	mux.HandleFunc("POST /v1/internal/workflow/sleep", s.auth(s.pinNSMW(s.handleWorkflowSleep)))
	mux.HandleFunc("POST /v1/internal/workflow/event/consume", s.auth(s.pinNSMW(s.handleWorkflowEventConsume)))
	mux.HandleFunc("GET /v1/internal/workflow/wait", s.auth(s.pinNSMW(s.handleWorkflowWait)))
	mux.HandleFunc("POST /v1/internal/workflow/wait", s.auth(s.pinNSMW(s.handleWorkflowWait)))
	mux.HandleFunc("DELETE /v1/internal/workflow/wait", s.auth(s.pinNSMW(s.handleWorkflowWait)))
	mux.HandleFunc("POST /v1/internal/workflow/finish", s.auth(s.pinNSMW(s.handleWorkflowFinish)))
	mux.HandleFunc("POST /v1/service/fetch", s.scopeAuth("service")(s.admit(s.handleServiceFetch)))
	mux.HandleFunc("POST /v1/service/run", s.scopeAuth("service")(s.admit(s.handleServiceRun)))
	mux.HandleFunc("POST /v1/queue/send", s.scopeAuth("queue")(s.admit(s.handleQueueSend)))
	mux.HandleFunc("POST /v1/internal/queue/transfer", s.auth(s.pinNSMW(s.handleQueueTransfer)))
	mux.HandleFunc("POST /v1/internal/queue/transfer-destination", s.auth(s.handleQueueTransferDestination))
	mux.HandleFunc("POST /v1/queue/send-batch", s.scopeAuth("queue")(s.admit(s.handleQueueSendBatch)))
	mux.HandleFunc("POST /v1/queue/claim", s.scopeAuth("queue")(s.admit(s.handleQueueClaim)))
	mux.HandleFunc("POST /v1/queue/ack", s.scopeAuth("queue")(s.admit(s.handleQueueAck)))
	mux.HandleFunc("POST /v1/queue/retry", s.scopeAuth("queue")(s.admit(s.handleQueueRetry)))
	mux.HandleFunc("DELETE /v1/kv/delete", s.scopeAuth("kv")(s.admit(s.handleKVDelete)))
	mux.HandleFunc("GET /v1/kv/list", s.scopeAuth("kv")(s.handleKVList))
	// Vectorize binding API (tenant, scoped token) + operator API (ADR-158).
	s.registerVectorizeRoutes(mux, true, s.auth)
	// Per-domain resource registry + operator stats (ADR-157). These are
	// operator endpoints (internal token / admin JWT), not tenant data-plane
	// paths, even though they share the /v1/<kind>/ prefix.
	s.registerResourceRoutes(mux, s.auth)
	return s.interactiveHydration(s.count(s.trace(s.peerIdentity(mux))))
}

// HTTP deadlines are not transmitted by clients. Explicitly classify
// request-driven cold work before any storage helper adds its own timeout.
func (s *Server) interactiveHydration(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		source := bucket.OtherHTTP
		path := r.URL.Path
		switch {
		case path == "/metrics" || path == "/healthz" || path == "/readyz":
			source = bucket.HealthHTTP
		case path == "/v1/control/routes":
			source = bucket.RouteProjection
		case path == "/v1/internal/resolve" || path == "/v1/internal/renew":
			source = bucket.OwnerRead
		case strings.HasPrefix(path, "/v1/control/") || strings.HasPrefix(path, "/v1/internal/control/"):
			source = bucket.ControlHTTP
		case strings.HasPrefix(path, "/v1/peer/"):
			source = bucket.PeerHTTP
		case strings.HasPrefix(path, "/v1/do/") || strings.HasPrefix(path, "/v1/internal/do/"):
			source = bucket.DOHTTP
		case strings.HasPrefix(path, "/v1/kv/") || strings.HasPrefix(path, "/v1/queue/") || strings.HasPrefix(path, "/v1/internal/worker/"):
			source = bucket.BindingHTTP
		}
		ctx := bucket.WithReadSource(r.Context(), source)
		next.ServeHTTP(w, r.WithContext(cellstore.WithInteractiveHydration(ctx)))
	})
}

func (s *Server) count(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.requests.Add(1)
		next.ServeHTTP(w, r)
	})
}

// trace starts a server span per request (ADR-167). The route pattern is only
// known after ServeMux routing, so the span is renamed at the end. The
// statusRecorder wrapper forwards Hijack/Flush so streaming endpoints keep
// working.
func (s *Server) trace(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !telemetry.Enabled() {
			next.ServeHTTP(w, r)
			return
		}
		ctx, span := telemetry.Start(r.Context(), r, "http.server", trace.SpanKindServer)
		rec := &statusRecorder{ResponseWriter: w}
		next.ServeHTTP(rec, r.WithContext(ctx))
		if p := r.Pattern; p != "" {
			span.SetName(r.Method + " " + p)
			span.SetAttributes(attribute.String("http.route", p))
		}
		span.SetAttributes(attribute.Int("http.status_code", rec.code()))
		span.End()
	})
}

// roleAuth checks the signing-key domain, not a caller-provided role claim.
func (s *Server) roleAuth(role string) func(http.HandlerFunc) http.HandlerFunc {
	return func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			kid, c, err := s.verifyBearer(r)
			if err != nil || kid != "token/"+role || c.Type != "internal" {
				writeErr(w, http.StatusUnauthorized, "unauthorized", role+" token required")
				return
			}
			next(w, withPrincipal(r, auth.Principal{Sub: c.Subject, Kind: "internal", All: true}))
		}
	}
}

// auth is the internal-role guard used by platform-internal endpoints.
func (s *Server) auth(next http.HandlerFunc) http.HandlerFunc { return s.roleAuth("internal")(next) }

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "node": s.Cfg.NodeID})
}

// processRSSBytes reads the process RSS when /proc is available.
func processRSSBytes() uint64 {
	b, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return 0
	}
	var size, resident uint64
	if _, err := fmt.Sscanf(string(b), "%d %d", &size, &resident); err != nil {
		return 0
	}
	return resident * uint64(os.Getpagesize())
}

// overloaded reports local capacity pressure (ADR-123).
func (s *Server) overloaded() bool {
	return s.Overloaded != nil && s.Overloaded()
}

func (s *Server) handleReady(w http.ResponseWriter, _ *http.Request) {
	if s.overloaded() {
		writeErr(w, http.StatusServiceUnavailable, "overloaded", "node is above its disk high watermark")
		return
	}
	if !s.readyFlag.Load() {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "starting"})
		return
	}
	if ok, reason := s.HyperdriveProxyReady(); !ok {
		writeErr(w, http.StatusServiceUnavailable, "hyperdrive_proxy_unavailable", reason)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "ready"})
}

// statusRecorder captures the response status for binding-call metrics.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	if r.status == 0 {
		r.status = code
	}
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.ResponseWriter.Write(b)
}

func (r *statusRecorder) code() int {
	if r.status == 0 {
		return http.StatusOK
	}
	return r.status
}

// Hijack lets streaming endpoints (peer stream) upgrade through the wrapper.
func (r *statusRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	if h, ok := r.ResponseWriter.(http.Hijacker); ok {
		if r.status == 0 {
			r.status = http.StatusSwitchingProtocols
		}
		return h.Hijack()
	}
	return nil, nil, fmt.Errorf("hijack not supported")
}

func (r *statusRecorder) Flush() {
	if f, ok := r.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// proofBucketBounds are the durability-proof latency buckets (seconds).
var proofBucketBounds = [6]float64{0.005, 0.025, 0.1, 0.5, 1, 5}

// proofHist is one namespace's durability-proof latency histogram (ADR-179).
type proofHist struct {
	buckets [6]atomic.Int64
	count   atomic.Int64
	micros  atomic.Int64
}

func (h *proofHist) observe(sec float64, micros int64) {
	h.count.Add(1)
	h.micros.Add(micros)
	for i, b := range proofBucketBounds {
		if sec <= b {
			h.buckets[i].Add(1)
		}
	}
}

// nsLabel bounds the ns label cardinality: known names pass through, the
// first MetricsNSMax distinct names are admitted, and the rest collapse to
// "other" so a busy fleet cannot explode a time series (ADR-179).
func (s *Server) nsLabel(ns string) string {
	if ns == "" {
		return "platform"
	}
	max := s.Cfg.MetricsNSMax
	s.nsMu.Lock()
	defer s.nsMu.Unlock()
	if _, ok := s.nsSeen[ns]; ok {
		return ns
	}
	if max > 0 && len(s.nsSeen) >= max {
		return "other"
	}
	if s.nsSeen == nil {
		s.nsSeen = map[string]struct{}{}
	}
	s.nsSeen[ns] = struct{}{}
	return ns
}

func (s *Server) proofFor(ns string) *proofHist {
	v, _ := s.proofByNS.LoadOrStore(ns, &proofHist{})
	return v.(*proofHist)
}

func (s *Server) recordCommit(mode string) {
	v, _ := s.commitModes.LoadOrStore(mode, &atomic.Uint64{})
	v.(*atomic.Uint64).Add(1)
}

// recordProof records one durability proof under its namespace (bounded label).
func (s *Server) recordProof(ns string, d time.Duration) {
	s.proofFor(s.nsLabel(ns)).observe(d.Seconds(), d.Microseconds())
}

// RecordCaptureEnsure records one capture.Ensure outcome (warm/resume/snapshot/
// plain/error) and its latency. The durability-proof histogram only covers
// Capture.Wait, so the cold snapshot cost needs its own series (ADR-272).
func (s *Server) RecordCaptureEnsure(sc cell.Scope, mode string, d time.Duration) {
	ns := s.nsLabel(sc.Namespace)
	v, _ := s.ensureByNS.LoadOrStore(ns, &proofHist{})
	v.(*proofHist).observe(d.Seconds(), d.Microseconds())
	k := ns + "|" + mode
	c, _ := s.ensureModes.LoadOrStore(k, &atomic.Int64{})
	c.(*atomic.Int64).Add(1)
}

// recordBindingCall records one tenant binding call per (ns, kind, outcome).
func (s *Server) recordBindingCall(ns, kind string, status int) {
	outcome := "error"
	switch {
	case status >= 200 && status < 300:
		outcome = "ok"
	case status == http.StatusForbidden || status == http.StatusUnauthorized || status == http.StatusTooManyRequests:
		outcome = "denied"
	}
	label := s.nsLabel(ns)
	v, _ := s.bindingCalls.LoadOrStore(label+"|"+kind+"|"+outcome, &atomic.Int64{})
	v.(*atomic.Int64).Add(1)
}

func (s *Server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("content-type", "text/plain; version=0.0.4")
	writeFmt(w, "# TYPE cellhive_commit_total counter\n")
	s.commitModes.Range(func(k, v any) bool {
		writeFmt(w, "cellhive_commit_total{mode=\"%s\"} %d\n", escapeLabel(k.(string)), v.(*atomic.Uint64).Load())
		return true
	})
	writeFmt(w, "# TYPE cellhive_live_followers gauge\ncellhive_live_followers %d\n", s.followerCount.Load())
	writeFmt(w, "# TYPE cellhive_requests_total counter\n")
	writeFmt(w, "cellhive_requests_total %d\n", s.requests.Load())
	writeFmt(w, "# TYPE cellhive_claims_total counter\n")
	writeFmt(w, "cellhive_claims_total %d\n", s.claims.Load())
	// Retain retired warm-loop counters at zero for dashboard compatibility.
	writeFmt(w, "# TYPE cellhive_hot_kv_access_refreshes_total counter\n")
	writeFmt(w, "cellhive_hot_kv_access_refreshes_total 0\n")
	writeFmt(w, "# TYPE cellhive_hot_kv_access_refresh_failures_total counter\n")
	writeFmt(w, "cellhive_hot_kv_access_refresh_failures_total 0\n")
	writeFmt(w, "# TYPE cellhive_append_total counter\n")
	writeFmt(w, "cellhive_append_total %d\n", s.appends.Load())
	writeFmt(w, "# TYPE cellhive_segments_read_total counter\n")
	writeFmt(w, "cellhive_segments_read_total %d\n", s.segments.Load())
	if s.Store != nil {
		open, evicted, sweeps := s.Store.Stats()
		writeFmt(w, "# TYPE cellhive_cellstore_open_cells gauge\n")
		writeFmt(w, "cellhive_cellstore_open_cells %d\n", open)
		writeFmt(w, "# TYPE cellhive_resident_cells gauge\n")
		writeFmt(w, "cellhive_resident_cells %d\n", open)
		writeFmt(w, "# TYPE cellhive_cellstore_evicted_total counter\n")
		writeFmt(w, "cellhive_cellstore_evicted_total %d\n", evicted)
		writeFmt(w, "# TYPE cellhive_cellstore_sweeps_total counter\n")
		writeFmt(w, "cellhive_cellstore_sweeps_total %d\n", sweeps)
		diskFiles, diskBytes := s.Store.DiskUsage()
		writeFmt(w, "# TYPE cellhive_cellstore_disk_files gauge\n")
		writeFmt(w, "cellhive_cellstore_disk_files %d\n", diskFiles)
		writeFmt(w, "# TYPE cellhive_cellstore_disk_bytes gauge\n")
		writeFmt(w, "cellhive_cellstore_disk_bytes %d\n", diskBytes)
		maxOpen, idleTTL := s.Store.Limits()
		writeFmt(w, "# TYPE cellhive_cellstore_max_open_cells gauge\n")
		writeFmt(w, "cellhive_cellstore_max_open_cells %d\n", maxOpen)
		writeFmt(w, "# TYPE cellhive_cellstore_idle_ttl_seconds gauge\n")
		writeFmt(w, "cellhive_cellstore_idle_ttl_seconds %g\n", idleTTL.Seconds())
	}
	{
		rs := restore.SnapshotStats()
		writeFmt(w, "# TYPE cellhive_restore_files_total counter\n")
		writeFmt(w, "cellhive_restore_files_total %d\n", rs.Files)
		writeFmt(w, "# TYPE cellhive_restore_image_bytes_total counter\n")
		writeFmt(w, "cellhive_restore_image_bytes_total %d\n", rs.Bytes)
		writeFmt(w, "# TYPE cellhive_restore_pages_total counter\n")
		writeFmt(w, "cellhive_restore_pages_total %d\n", rs.Pages)
		writeFmt(w, "# TYPE cellhive_restore_last_image_bytes gauge\n")
		writeFmt(w, "cellhive_restore_last_image_bytes %d\n", rs.LastSize)
		writeFmt(w, "# TYPE cellhive_restore_max_image_bytes gauge\n")
		writeFmt(w, "cellhive_restore_max_image_bytes %d\n", rs.MaxSize)
	}
	{
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		writeFmt(w, "# TYPE cellhive_go_heap_alloc_bytes gauge\n")
		writeFmt(w, "cellhive_go_heap_alloc_bytes %d\n", ms.HeapAlloc)
		writeFmt(w, "# TYPE cellhive_go_heap_inuse_bytes gauge\n")
		writeFmt(w, "cellhive_go_heap_inuse_bytes %d\n", ms.HeapInuse)
		writeFmt(w, "# TYPE cellhive_go_heap_sys_bytes gauge\n")
		writeFmt(w, "cellhive_go_heap_sys_bytes %d\n", ms.HeapSys)
		writeFmt(w, "# TYPE cellhive_go_total_alloc_bytes counter\n")
		writeFmt(w, "cellhive_go_total_alloc_bytes %d\n", ms.TotalAlloc)
		writeFmt(w, "# TYPE cellhive_go_gc_total counter\n")
		writeFmt(w, "cellhive_go_gc_total %d\n", ms.NumGC)
		writeFmt(w, "# TYPE cellhive_process_rss_bytes gauge\n")
		writeFmt(w, "cellhive_process_rss_bytes %d\n", processRSSBytes())
	}
	if bs, ok := s.Bucket.(bucket.Statser); ok {
		ops := bs.Stats()
		writeFmt(w, "# TYPE cellhive_list_calls_total counter\n")
		writeFmt(w, "cellhive_list_calls_total %d\n", ops["list"])
		writeFmt(w, "# TYPE cellhive_bucket_ops_total counter\n")
		names := make([]string, 0, len(ops))
		for op := range ops {
			names = append(names, op)
		}
		sort.Strings(names)
		for _, op := range names {
			writeFmt(w, "cellhive_bucket_ops_total{op=\"%s\"} %d\n", escapeLabel(op), ops[op])
		}
	}
	{
		writeFmt(w, "# TYPE cellhive_bucket_http_responses_total counter\n")
		for labels, n := range bucket.StorageResponses() {
			writeFmt(w, "cellhive_bucket_http_responses_total{source=%q,key_class=%q,method=%q,status=\"%d\"} %d\n", labels.Source, labels.KeyClass, labels.Method, labels.Status, n)
		}
		writeFmt(w, "# TYPE cellhive_bucket_get_attempts_total counter\n")
		for labels, n := range bucket.ObjectGetAttempts() {
			writeFmt(w, "cellhive_bucket_get_attempts_total{source=%q,key_class=%q,via=%q} %d\n", labels.Source, labels.KeyClass, labels.Via, n)
		}
		as := bucket.AuthorityStats()
		for _, m := range []struct {
			name  string
			value uint64
		}{
			{"cellhive_authority_retired_deleted_total", as["retired_deleted"]},
			{"cellhive_authority_retired_delete_failures_total", as["retired_delete_failed"]},
			{"cellhive_authority_gc_page_scans_total", as["gc_page_scans"]},
			{"cellhive_authority_gc_page_candidates_total", as["gc_page_candidates"]},
			{"cellhive_authority_gc_page_deleted_total", as["gc_page_deleted"]},
			{"cellhive_authority_gc_page_delete_failures_total", as["gc_page_delete_failed"]},
		} {
			writeFmt(w, "# TYPE %s counter\n", m.name)
			writeFmt(w, "%s %d\n", m.name, m.value)
		}
	}
	{
		st := pagedvfs.SnapshotStatsAll()
		writeFmt(w, "# TYPE cellhive_paged_cells gauge\n")
		writeFmt(w, "cellhive_paged_cells %d\n", st.Cells)
		writeFmt(w, "# TYPE cellhive_paged_faults_total counter\n")
		writeFmt(w, "cellhive_paged_faults_total %d\n", st.Faults)
		writeFmt(w, "# TYPE cellhive_paged_runs_total counter\n")
		writeFmt(w, "cellhive_paged_runs_total %d\n", st.Runs)
		writeFmt(w, "# TYPE cellhive_paged_prefetch_hits_total counter\n")
		writeFmt(w, "cellhive_paged_prefetch_hits_total %d\n", st.PrefetchHits)
		writeFmt(w, "# TYPE cellhive_paged_hydrated_pages gauge\n")
		writeFmt(w, "cellhive_paged_hydrated_pages %d\n", st.HydratedPages)
		writeFmt(w, "# TYPE cellhive_paged_total_pages gauge\n")
		writeFmt(w, "cellhive_paged_total_pages %d\n", st.TotalPages)
	}
	if s.Owner != nil {
		writeFmt(w, "# TYPE cellhive_owned_cells gauge\n")
		writeFmt(w, "cellhive_owned_cells %d\n", len(s.Owner.OwnedScopes()))
	}
	if s.Uploader != nil {
		up := s.Uploader.Stats()
		for _, key := range []string{"enqueue_calls", "sync_fallbacks"} {
			writeFmt(w, "# TYPE cellhive_upload_%s_total counter\n", key)
			writeFmt(w, "cellhive_upload_%s_total %d\n", key, up[key])
		}
		// Fixed stages only: totals overlap and are not request percentiles.
		for _, stage := range []string{"enqueue", "sync_fallback", "spool_append", "spool_lock_wait", "spool_encode", "spool_write", "spool_dir_sync"} {
			if us, ok := up[stage+"_us"]; ok {
				writeFmt(w, "# TYPE cellhive_upload_%s_seconds_total counter\n", stage)
				writeFmt(w, "cellhive_upload_%s_seconds_total %g\n", stage, float64(us)/1e6)
			}
		}
		writeFmt(w, "# TYPE cellhive_upload_batches_total counter\n")
		writeFmt(w, "cellhive_upload_batches_total %d\n", up["batches"])
		writeFmt(w, "# TYPE cellhive_upload_segments_total counter\n")
		writeFmt(w, "cellhive_upload_segments_total %d\n", up["segments"])
		writeFmt(w, "# TYPE cellhive_upload_dropped_total counter\n")
		writeFmt(w, "cellhive_upload_dropped_total %d\n", up["dropped"])
		writeFmt(w, "# TYPE cellhive_upload_deferred_total counter\n")
		writeFmt(w, "cellhive_upload_deferred_total %d\n", up["deferred"])
		writeFmt(w, "# TYPE cellhive_upload_replayed_total counter\n")
		writeFmt(w, "cellhive_upload_replayed_total %d\n", up["replayed"])
		writeFmt(w, "# TYPE cellhive_upload_spool gauge\n")
		writeFmt(w, "cellhive_upload_spool %d\n", up["spool"])
		if _, ok := up["spool_file_syncs"]; ok {
			// Spool durability telemetry (ADR-171): fsync counts + time.
			writeFmt(w, "# TYPE cellhive_upload_spool_file_syncs_total counter\n")
			writeFmt(w, "cellhive_upload_spool_file_syncs_total %d\n", up["spool_file_syncs"])
			writeFmt(w, "# TYPE cellhive_upload_spool_dir_syncs_total counter\n")
			writeFmt(w, "cellhive_upload_spool_dir_syncs_total %d\n", up["spool_dir_syncs"])
			writeFmt(w, "# TYPE cellhive_upload_spool_sync_seconds_total counter\n")
			writeFmt(w, "cellhive_upload_spool_sync_seconds_total %g\n", float64(up["spool_sync_us"])/1e6)
		}
	}
	// Binding calls by kind and outcome (ADR-165).
	{
		keys := make([]string, 0, 8)
		s.bindingCalls.Range(func(k, v any) bool {
			keys = append(keys, k.(string))
			return true
		})
		if len(keys) > 0 {
			sort.Strings(keys)
			writeFmt(w, "# TYPE cellhive_binding_calls_total counter\n")
			for _, k := range keys {
				ns, rest, _ := strings.Cut(k, "|")
				kind, outcome, _ := strings.Cut(rest, "|")
				v, _ := s.bindingCalls.Load(k)
				writeFmt(w, "cellhive_binding_calls_total{ns=\"%s\",kind=\"%s\",outcome=\"%s\"} %d\n", escapeLabel(ns), escapeLabel(kind), escapeLabel(outcome), v.(*atomic.Int64).Load())
			}
		}
	}
	// Durability proof latency histogram per namespace (ADR-165/179). Buckets
	// are cumulative (recordProof increments every le >= the observation).
	{
		writeFmt(w, "# TYPE cellhive_durability_proof_seconds histogram\n")
		nss := make([]string, 0, 8)
		s.proofByNS.Range(func(k, _ any) bool { nss = append(nss, k.(string)); return true })
		sort.Strings(nss)
		for _, ns := range nss {
			v, ok := s.proofByNS.Load(ns)
			if !ok {
				continue
			}
			h := v.(*proofHist)
			for i, b := range proofBucketBounds {
				writeFmt(w, "cellhive_durability_proof_seconds_bucket{ns=\"%s\",le=\"%s\"} %d\n", escapeLabel(ns), escapeLabel(strconv.FormatFloat(b, 'g', -1, 64)), h.buckets[i].Load())
			}
			writeFmt(w, "cellhive_durability_proof_seconds_bucket{ns=\"%s\",le=\"+Inf\"} %d\n", escapeLabel(ns), h.count.Load())
			writeFmt(w, "cellhive_durability_proof_seconds_sum{ns=\"%s\"} %g\n", escapeLabel(ns), float64(h.micros.Load())/1e6)
			writeFmt(w, "cellhive_durability_proof_seconds_count{ns=\"%s\"} %d\n", escapeLabel(ns), h.count.Load())
		}
	}
	// Capture Ensure latency/outcomes per namespace (ADR-272). This is where the
	// cold full-page snapshot cost shows up; the proof histogram does not cover
	// it.
	{
		writeFmt(w, "# TYPE cellhive_capture_ensure_seconds histogram\n")
		nss := make([]string, 0, 8)
		s.ensureByNS.Range(func(k, _ any) bool { nss = append(nss, k.(string)); return true })
		sort.Strings(nss)
		for _, ns := range nss {
			v, ok := s.ensureByNS.Load(ns)
			if !ok {
				continue
			}
			h := v.(*proofHist)
			for i, b := range proofBucketBounds {
				writeFmt(w, "cellhive_capture_ensure_seconds_bucket{ns=\"%s\",le=\"%s\"} %d\n", escapeLabel(ns), escapeLabel(strconv.FormatFloat(b, 'g', -1, 64)), h.buckets[i].Load())
			}
			writeFmt(w, "cellhive_capture_ensure_seconds_bucket{ns=\"%s\",le=\"+Inf\"} %d\n", escapeLabel(ns), h.count.Load())
			writeFmt(w, "cellhive_capture_ensure_seconds_sum{ns=\"%s\"} %g\n", escapeLabel(ns), float64(h.micros.Load())/1e6)
			writeFmt(w, "cellhive_capture_ensure_seconds_count{ns=\"%s\"} %d\n", escapeLabel(ns), h.count.Load())
		}
	}
	{
		writeFmt(w, "# TYPE cellhive_capture_ensure_total counter\n")
		keys := make([]string, 0, 8)
		s.ensureModes.Range(func(k, _ any) bool { keys = append(keys, k.(string)); return true })
		sort.Strings(keys)
		for _, k := range keys {
			ns, mode, _ := strings.Cut(k, "|")
			v, _ := s.ensureModes.Load(k)
			writeFmt(w, "cellhive_capture_ensure_total{ns=\"%s\",mode=\"%s\"} %d\n", escapeLabel(ns), escapeLabel(mode), v.(*atomic.Int64).Load())
		}
	}
	// Replication compaction/GC diagnostics (ADR-309). These are the last
	// recorded values from Compact, not a bucket List per scrape.
	{
		stats := compaction.SnapshotMetrics()
		writeFmt(w, "# TYPE cellhive_l0_backlog_objects gauge\n")
		writeFmt(w, "# TYPE cellhive_l0_backlog_bytes gauge\n")
		writeFmt(w, "# TYPE cellhive_l0_backlog_bytes_known gauge\n")
		writeFmt(w, "# TYPE cellhive_oldest_l0_age_seconds gauge\n")
		writeFmt(w, "# TYPE cellhive_last_compaction_lag_seconds gauge\n")
		writeFmt(w, "# TYPE cellhive_l1_generations gauge\n")
		writeFmt(w, "# TYPE cellhive_deferred_gc_bytes gauge\n")
		writeFmt(w, "# TYPE cellhive_retained_epochs gauge\n")
		writeFmt(w, "# TYPE cellhive_retired_epochs gauge\n")
		writeFmt(w, "# TYPE cellhive_gc_stats_error gauge\n")
		for _, rec := range stats {
			st := rec.Stats
			label := escapeLabel(st.Scope)
			writeFmt(w, "cellhive_l0_backlog_objects{scope=\"%s\"} %d\n", label, st.L0BacklogObjects)
			writeFmt(w, "cellhive_l0_backlog_bytes{scope=\"%s\"} %d\n", label, st.L0BacklogBytes)
			writeFmt(w, "cellhive_l0_backlog_bytes_known{scope=\"%s\"} %d\n", label, boolGauge(st.L0BacklogBytesKnown))
			writeFmt(w, "cellhive_oldest_l0_age_seconds{scope=\"%s\"} %d\n", label, st.OldestL0AgeSeconds)
			writeFmt(w, "cellhive_last_compaction_lag_seconds{scope=\"%s\"} %d\n", label, st.LastCompactionLagSeconds)
			writeFmt(w, "cellhive_l1_generations{scope=\"%s\"} %d\n", label, st.L1Generations)
			writeFmt(w, "cellhive_deferred_gc_bytes{scope=\"%s\"} %d\n", label, st.DeferredGCBytes)
			writeFmt(w, "cellhive_retained_epochs{scope=\"%s\"} %d\n", label, st.RetainedEpochs)
			writeFmt(w, "cellhive_retired_epochs{scope=\"%s\"} %d\n", label, st.RetiredEpochs)
			errG := 0
			if rec.Error != "" {
				errG = 1
			}
			writeFmt(w, "cellhive_gc_stats_error{scope=\"%s\"} %d\n", label, errG)
		}
	}
	// Owner lifecycle (ADR-165).
	if s.Owner != nil {
		st := s.Owner.ClaimStats()
		writeFmt(w, "# TYPE cellhive_owner_epoch_changes_total counter\n")
		writeFmt(w, "cellhive_owner_epoch_changes_total{role=\"owner\"} %d\n", st["epoch_bumps"])
		writeFmt(w, "# TYPE cellhive_takeover_total counter\n")
		for _, o := range []string{"success", "failed", "blocked"} {
			var v int64
			switch o {
			case "success":
				v = st["takeover_success"]
			case "failed":
				v = st["takeover_failed"]
			case "blocked":
				v = st["takeover_blocked"]
			}
			writeFmt(w, "cellhive_takeover_total{outcome=\"%s\"} %d\n", escapeLabel(o), v)
		}
	}
	writeFmt(w, "# TYPE cellhive_route_projection_version gauge\n")
	writeFmt(w, "cellhive_route_projection_version %d\n", s.projRev.Load())
	if s.PeerShipper != nil {
		fired, won := s.PeerShipper.HedgeStats()
		writeFmt(w, "# TYPE cellhive_peer_hedge_fired_total counter\n")
		writeFmt(w, "cellhive_peer_hedge_fired_total %d\n", fired)
		writeFmt(w, "# TYPE cellhive_peer_hedge_won_total counter\n")
		writeFmt(w, "cellhive_peer_hedge_won_total %d\n", won)
	}
	// Fleet replication bytes (ADR-166).
	writeFmt(w, "# TYPE cellhive_replication_bytes_total counter\n")
	var shipped int64
	if s.PeerShipper != nil {
		shipped = s.PeerShipper.ReplicationBytes()
	}
	writeFmt(w, "cellhive_replication_bytes_total{kind=\"shipped\"} %d\n", shipped)
	writeFmt(w, "cellhive_replication_bytes_total{kind=\"received\"} %d\n", s.peerRecvBytes.Load())
	writeFmt(w, "# TYPE cellhive_peer_session_capacity_rejections_total counter\n")
	writeFmt(w, "cellhive_peer_session_capacity_rejections_total %d\n", s.peerCapacityRejects.Load())
	// Timer dispatch outcomes (ADR-166).
	if fs := timer.FireStats(); len(fs) > 0 {
		keys := make([]string, 0, len(fs))
		for k := range fs {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		writeFmt(w, "# TYPE cellhive_waker_fires_total counter\n")
		for _, k := range keys {
			kind, outcome, _ := strings.Cut(k, "|")
			writeFmt(w, "cellhive_waker_fires_total{kind=\"%s\",outcome=\"%s\"} %d\n", escapeLabel(kind), escapeLabel(outcome), fs[k])
		}
	}
}

func (s *Server) handleDiagnose(w http.ResponseWriter, r *http.Request) {
	if err := bucket.Diagnose(r.Context(), s.Bucket); err != nil {
		writeErr(w, http.StatusInternalServerError, "diagnose_failed", err.Error())
		return
	}
	out := map[string]any{
		"status": "ok", "node": s.Cfg.NodeID,
		"proto_version": cell.ProtoVersion,
		"requests":      s.requests.Load(), "claims": s.claims.Load(), "commits": s.commits.Load(),
		"segments": s.segments.Load(),
	}
	if s.Store != nil {
		open, evicted, sweeps := s.Store.Stats()
		diskFiles, diskBytes := s.Store.DiskUsage()
		out["cellstore"] = map[string]any{
			"open_cells": open, "evicted_total": evicted, "sweeps_total": sweeps,
			"disk_files": diskFiles, "disk_bytes": diskBytes,
		}
	}
	if s.Admission != nil {
		out["admission"] = map[string]any{
			"enabled": s.Admission.Enabled(),
			"allowed": s.Admission.Allowed(),
			"shed":    s.Admission.Shed(),
		}
	}
	if s.Advisor != nil {
		if plan, err := s.Advisor.Recommend(r.Context()); err == nil {
			out["capacity"] = plan
		}
	}
	writeJSON(w, http.StatusOK, out)
}

type resolveResp struct {
	Owned   bool        `json:"owned"`
	Owner   *cell.Owner `json:"owner,omitempty"`
	Etag    string      `json:"etag,omitempty"`
	Expired bool        `json:"expired"`
}

// ownerLive is the ADR-273 liveness check. Legacy/DO records still use Expiry.
func boolGauge(v bool) int {
	if v {
		return 1
	}
	return 0
}

func (s *Server) ownerLive(ctx context.Context, o cell.Owner, now time.Time) bool {
	if s.Owner == nil {
		return !o.Expired(now)
	}
	live, err := s.Owner.Live(ctx, o, now)
	return err == nil && live
}

// routeLive uses the lease evidence already obtained by ResolveRoute.
func (s *Server) routeLive(ctx context.Context, sc cell.Scope, o cell.Owner, now time.Time) bool {
	live, err := s.Owner.LiveRoute(ctx, sc, o, now)
	return err == nil && live
}

// ackAllowed is the ADR-273 self-fence: a node that cannot prove its node
// lease is fresh must not acknowledge writes, even if the owner record still
// names it. Capture-loop commits take the same check.
func (s *Server) ackAllowed(now time.Time) bool {
	if s.Lease == nil {
		return true
	}
	// A live peer on the pre-ADR-273 owner protocol may take over cells we are
	// serving (it judges owners by Expiry, which is no longer renewed). Refuse to
	// ack while one is visible rather than risk two writers.
	return s.Lease.Healthy(now) && !s.Lease.LegacyPeerVisible(now)
}

func (s *Server) handleResolve(w http.ResponseWriter, r *http.Request) {
	sc, err := cell.ParseScope(r.URL.Query().Get("scope"))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_scope", err.Error())
		return
	}
	o, e, err := s.Owner.Resolve(r.Context(), sc)
	if errors.Is(err, owner.ErrUnowned) {
		writeJSON(w, http.StatusOK, resolveResp{Owned: false})
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "resolve_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, resolveResp{Owned: true, Owner: &o, Etag: e, Expired: !s.ownerLive(r.Context(), o, time.Now())})
}

type scopeReq struct {
	Scope string `json:"scope"`
	Epoch uint64 `json:"epoch,omitempty"`
	// ProtoVersion is the caller's cell protocol version (optional; "" = v1).
	ProtoVersion string `json:"proto_version,omitempty"`
}

// SetDraining marks the node as draining: it stops accepting new cells. In-flight
// work continues to completion so the caller can then seal and release.
func (s *Server) SetDraining(v bool) { s.draining.Store(v) }

// Draining reports whether the node is draining.
func (s *Server) Draining() bool { return s.draining.Load() }

func (s *Server) handleClaim(w http.ResponseWriter, r *http.Request) {
	if s.draining.Load() {
		writeErr(w, http.StatusServiceUnavailable, "draining", "node is draining; not accepting new cells")
		return
	}
	var req scopeReq
	if !decode(w, r, &req) {
		return
	}
	if !cell.SupportedProtoVersion(req.ProtoVersion) {
		writeErr(w, http.StatusConflict, "protocol_unsupported", "unsupported proto_version "+req.ProtoVersion)
		return
	}
	sc, err := cell.ParseScope(req.Scope)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_scope", err.Error())
		return
	}
	if s.overloaded() {
		writeErr(w, http.StatusServiceUnavailable, "overloaded", "node is above its disk high watermark")
		return
	}
	// Claiming may take over from a peer (or from nobody): drop any stale local
	// copy first so the claim cannot capture on top of a foreign lineage.
	if err := s.invalidateStaleLocal(r.Context(), sc); err != nil {
		writeErr(w, 503, "local_invalidation_failed", err.Error())
		return
	}
	o, err := s.Owner.Claim(r.Context(), sc, time.Now())
	s.claims.Add(1)
	switch {
	case errors.Is(err, owner.ErrOwnerLive):
		writeJSON(w, http.StatusConflict, map[string]any{"error": "owner_live", "owner": o})
	case errors.Is(err, bucket.ErrPrecondition):
		writeErr(w, http.StatusConflict, "claim_race", "lost the conditional write; re-resolve")
	case err != nil:
		writeErr(w, http.StatusInternalServerError, "claim_failed", err.Error())
	default:
		// A (re)claimed cell may hold pending timers (takeover/restart); register
		// them so the local runner schedules them (ADR-099).
		s.enqueuePendingTimers(sc)
		writeJSON(w, http.StatusOK, map[string]any{"owner": o})
	}
}

// enqueuePendingTimers registers a claimed cell's pending timers off the request
// path. Opening a cold timer cell can hydrate a large chain; doing that inline
// made invocation/KV requests pile up behind it and OOM the cell-agent.
func (s *Server) enqueuePendingTimers(sc cell.Scope) {
	// Native DO SQLite is owned by workerd; its alarm schedule is maintained
	// separately. Opening a generic CellStore here creates a competing empty DB.
	if !sc.IsReservedClass() || sc.Class == DOClass {
		return
	}
	key := sc.String()
	s.timerRegMu.Lock()
	if s.timerRegPending == nil {
		s.timerRegPending = map[string]bool{}
	}
	if s.timerRegPending[key] {
		s.timerRegMu.Unlock()
		return
	}
	s.timerRegPending[key] = true
	s.timerRegWG.Add(1)
	s.timerRegMu.Unlock()
	go func() {
		defer s.timerRegWG.Done()
		defer func() {
			s.timerRegMu.Lock()
			delete(s.timerRegPending, key)
			s.timerRegMu.Unlock()
		}()
		s.registerPendingTimers(context.Background(), sc)
	}()
}

// WaitBackground waits for asynchronous claim work. Tests use it before
// removing a temporary data directory; production servers are long-lived.
func (s *Server) WaitBackground() { s.timerRegWG.Wait() }

// registerPendingTimers arms the local runner for a scope that already holds a
// pending timer (e.g. a cell this node just claimed). It is only called from the
// asynchronous enqueue path.
func (s *Server) registerPendingTimers(ctx context.Context, sc cell.Scope) {
	ctx, span := telemetry.Tracer().Start(ctx, "cell.register_pending_timers")
	defer span.End()
	span.SetAttributes(attribute.String("cell.scope", sc.String()))
	if s.Timers == nil || s.OpenTimer == nil {
		return
	}
	st, err := s.OpenTimer(ctx, sc)
	if err != nil {
		return
	}
	if next, err := st.NextDue(ctx); err == nil && next > 0 {
		s.Timers.Arm(sc.String(), next)
	}
}

func (s *Server) handleRenew(w http.ResponseWriter, r *http.Request) {
	var req scopeReq
	if !decode(w, r, &req) {
		return
	}
	sc, err := cell.ParseScope(req.Scope)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_scope", err.Error())
		return
	}
	o, err := s.Owner.Renew(r.Context(), sc, req.Epoch, time.Now())
	switch {
	case errors.Is(err, owner.ErrNotOwner):
		writeErr(w, http.StatusConflict, "not_owner", "this node is not the scope owner")
	case errors.Is(err, owner.ErrEpochMismatch):
		writeErr(w, http.StatusConflict, "epoch_mismatch", "ownership moved")
	case err != nil:
		writeErr(w, http.StatusInternalServerError, "renew_failed", err.Error())
	default:
		writeJSON(w, http.StatusOK, map[string]any{"owner": o})
	}
}

func (s *Server) handleRelease(w http.ResponseWriter, r *http.Request) {
	var req scopeReq
	if !decode(w, r, &req) {
		return
	}
	sc, err := cell.ParseScope(req.Scope)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_scope", err.Error())
		return
	}
	if err := s.Owner.Release(r.Context(), sc, req.Epoch); err != nil {
		writeErr(w, http.StatusConflict, "release_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "released"})
}

// forwardOrClaim makes a cell write work on any node (ADR-118): if another live
// node owns the scope, the request is forwarded to it; if the scope is unowned
// or its lease expired, this node claims it and proceeds locally. It returns true
// when it already handled the request (forwarded, or an error response written).
// Ownership remains an internal single-writer fence; callers never need to know
// who owns a cell.
func (s *Server) forwardOrClaim(w http.ResponseWriter, r *http.Request, sc cell.Scope, preRead []byte) bool {
	// Admin requests enter through AdminHandler and must stay on the owner's
	// admin listener. Data-plane requests keep using the REST listener.
	admin := isAdminForward(r.Context())
	return s.forwardOrClaimMode(w, r, sc, preRead, admin)
}

func (s *Server) forwardOrClaimMode(w http.ResponseWriter, r *http.Request, sc cell.Scope, preRead []byte, admin bool) bool {
	if s.Owner == nil {
		return false
	}
	o, _, err := s.Owner.ResolveRoute(r.Context(), sc)
	now := time.Now()
	switch {
	case err == nil && s.routeLive(r.Context(), sc, o, now):
		if o.Node == s.Cfg.NodeID {
			if o.Session == s.Owner.Session {
				s.Owner.TrackLocal(sc, o)
				return false
			}
			writeErr(w, http.StatusServiceUnavailable, "owner_session_mismatch", "scope belongs to another process session")
			return true
		}
		s.Owner.Forget(sc, 0)
		return s.forwardNonOwner(w, r, sc, preRead, admin)
	case err == nil || errors.Is(err, owner.ErrUnowned):
		if local, ok := s.Owner.LeaseView.(*lease.Manager); err == nil && ok && local == s.Lease && o.Node == s.Cfg.NodeID && o.Session == s.Owner.Session && o.Liveness == "node-lease" {
			// A self owner whose node lease is no longer healthy cannot safely
			// reclaim the same record and serve stale reads before peers take over.
			writeErr(w, http.StatusServiceUnavailable, "owner_lease_unhealthy", "local owner lease is not healthy")
			return true
		}
		// Unowned or lease expired: claim it and proceed, unless this node is
		// above its disk high watermark (then a peer should take it).
		if s.overloaded() {
			writeErr(w, http.StatusServiceUnavailable, "overloaded", "node is above its disk high watermark")
			return true
		}
		// The local file may be a replica left from another owner. Drop it
		// before the claim makes this process visible as the new writer.
		if r.Context().Value(ctxScopePreInvalidated) != sc.String() {
			if err := s.invalidateStaleLocal(r.Context(), sc); err != nil {
				writeErr(w, 503, "local_invalidation_failed", err.Error())
				return true
			}
		}
		claimed, cerr := s.Owner.Claim(r.Context(), sc, now)
		switch {
		case cerr == nil:
			s.enqueuePendingTimers(sc)
			return false
		case errors.Is(cerr, owner.ErrOwnerLive):
			if claimed.Node != s.Cfg.NodeID && claimed.Address != "" {
				return s.forwardNonOwner(w, r, sc, preRead, admin)
			}
			if claimed.Node == s.Cfg.NodeID && claimed.Session == s.Owner.Session {
				s.Owner.TrackLocal(sc, claimed)
				return false
			}
			writeErr(w, http.StatusServiceUnavailable, "owner_session_mismatch", "scope belongs to another process session")
			return true
		case errors.Is(cerr, bucket.ErrPrecondition):
			// Lost the claim race: re-resolve. A concurrent request on this same
			// node may have won, in which case this request can proceed locally.
			if o2, _, rerr := s.Owner.ResolveCached(r.Context(), sc, 0); rerr == nil {
				if o2.Node == s.Cfg.NodeID && o2.Session == s.Owner.Session && s.ownerLive(r.Context(), o2, time.Now()) {
					s.Owner.TrackLocal(sc, o2)
					return false
				}
				if o2.Node != s.Cfg.NodeID && s.ownerLive(r.Context(), o2, time.Now()) && o2.Address != "" {
					return s.forwardNonOwner(w, r, sc, preRead, admin)
				}
			}
			writeErr(w, http.StatusServiceUnavailable, "claim_race", "scope owner changed during claim")
			return true
		default:
			writeErr(w, http.StatusServiceUnavailable, "claim_failed", cerr.Error())
			return true
		}
	default:
		writeErr(w, http.StatusServiceUnavailable, "owner_resolve_failed", err.Error())
		return true
	}
}

// forwardRead also claims an unowned/expired scope before reading: claim first
// recovers the former owner's acknowledged tail, then the cold local file is
// restored from the authoritative chain (ADR-229).
func (s *Server) forwardRead(w http.ResponseWriter, r *http.Request, sc cell.Scope, preRead []byte) bool {
	return s.forwardOrClaim(w, r, sc, preRead)
}

// invalidateStaleLocal drops a locally cached cell whose scope this node does
// not own. A node that was down while a peer took the cell over holds a complete
// but stale SQLite file; serving it would return old rows, and re-claiming on
// top of it would fork the replica chain. Dropping it makes the next open a cold
// restore from the durable chain (celld's took_over rule, crates/logic/restore.rs).
//
// It must run OUTSIDE a BeginRequest gate for the scope: Forget waits for the
// scope's in-flight requests to drain, so calling it from inside a gated request
// would wait on itself. scopeAuth calls it before opening the gate.
func (s *Server) invalidateStaleLocal(ctx context.Context, sc cell.Scope) error {
	if s.Owner == nil || s.Store == nil {
		return nil
	}
	o, _, err := s.Owner.ResolveRoute(ctx, sc)
	if err != nil && !errors.Is(err, owner.ErrUnowned) {
		return err
	}
	if err == nil {
		if o.Node == s.Cfg.NodeID {
			return nil
		}
		s.Owner.Forget(sc, 0)
		if s.routeLive(ctx, sc, o, time.Now()) && o.Address != "" {
			return nil
		}
	}
	if s.overloaded() {
		return errors.New("node is above its disk high watermark")
	}
	// Reset and claim share the owner's per-scope gate with background claims.
	// Publish ownership before BeginRequest can admit this request; otherwise
	// concurrent cold requests invalidate each other's newly admitted cells.
	// A stale cell can still be draining a request or finishing hydration when
	// ownership acquisition reaches the reset hook. Retry briefly here instead
	// of surfacing a transient 503 to the caller. The reset remains nonblocking
	// so it can never wait on the request that is performing this acquisition.
	const maxAttempts = 8
	backoff := 10 * time.Millisecond
	_, err = s.Owner.ClaimWithReset(ctx, sc, time.Now(), func(ctx context.Context, sc cell.Scope) error {
		for attempt := 0; attempt < maxAttempts; attempt++ {
			ok, err := s.Store.TryInvalidate(ctx, sc, nil)
			if err != nil {
				return err
			}
			if ok {
				return nil
			}
			if attempt+1 == maxAttempts {
				return errors.New("stale local cell is busy; retry ownership acquisition")
			}
			t := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				t.Stop()
				return ctx.Err()
			case <-t.C:
			}
			if backoff < 200*time.Millisecond {
				backoff *= 2
			}
		}
		return errors.New("stale local cell is busy; retry ownership acquisition")
	})
	if errors.Is(err, owner.ErrOwnerLive) {
		return nil // The handler resolves and forwards to the winning peer.
	}
	if err == nil {
		s.enqueuePendingTimers(sc)
	}
	return err
}

// gateScope returns the cell scope a binding request touches, mirroring gateKey.
// ok is false when the scope is namespace-level (no per-cell gate).
func (s *Server) gateScope(ctx context.Context, kind, ns, name string, q url.Values) (cell.Scope, bool) {
	switch kind {
	case "kv":
		if sc, err := s.kvScopeFor(ctx, ns, name); err == nil {
			return sc, true
		}
	case "d1":
		if db := q.Get("db"); db != "" {
			return d1.Scope(ns, db), true
		}
	case "queue":
		if id, ok := ctx.Value(ctxQueueStorage).(string); ok && id != "" {
			return queue.Scope(ns, id), true
		}
		if n := q.Get("queue"); n != "" {
			return queue.Scope(ns, n), true
		}
	case "workflow":
		if n := q.Get("workflow"); n != "" {
			return workflow.Scope(ns, n), true
		}
	case "vectorize":
		if name != "" {
			return vectorize.Scope(ns, name), true
		}
	}
	return cell.Scope{}, false
}

// refreshOwner invalidates the cached owner record and re-resolves it, reporting
// a live peer address that this node can forward to.
func (s *Server) refreshOwner(r *http.Request, sc cell.Scope) (ownerclient.Hint, bool) {
	s.Owner.Invalidate(sc)
	o, _, err := s.Owner.ResolveCached(r.Context(), sc, 0)
	if err != nil || o.Node == s.Cfg.NodeID || o.Address == "" || !s.ownerLive(r.Context(), o, time.Now()) {
		return ownerclient.Hint{}, false
	}
	return ownerclient.Hint{Address: o.Address}, true
}

// isDialError reports whether a transport error failed before the request was
// written (a connect/dial failure), so one retry cannot double-apply it.
func isDialError(err error) bool {
	var op *net.OpError
	if errors.As(err, &op) {
		return op.Op == "dial"
	}
	return errors.Is(err, syscall.ECONNREFUSED)
}

// forwardIfNonOwner forwards a request to the scope's owner when this node is
// not the owner (ADR-003): any replica accepts a request, and a non-owner replica
// forwards it. It returns false (a no-op) when this node is the owner, the owner
// has no reachable address or is expired, or the request was already forwarded
// once (loop guard). preRead is an already-buffered body, or nil to read it.
// errForwardTooLarge marks a forward refused because the request body exceeded
// the forward cap.
var errForwardTooLarge = errors.New("forward: request exceeds cap")

// forwardTo resolves the scope owner and performs the forwarding attempt(s),
// applying the ADR-120 retry taxonomy. forwarded=false means the caller must
// handle the request locally (this node owns the scope, or forwarding is off).
// The returned response body is the caller's responsibility to close.
func (s *Server) forwardTo(r *http.Request, sc cell.Scope, preRead []byte) (*http.Response, bool, error) {
	if r.Header.Get(ownerclient.ForwardedHeader) != "" {
		return nil, false, nil // already forwarded once: handle locally, fail closed on epoch
	}
	if s.Owner == nil {
		return nil, false, nil
	}
	o, _, err := s.Owner.ResolveForwardRoute(r.Context(), sc)
	if err != nil || o.Node == s.Cfg.NodeID || o.Address == "" || !s.routeLive(r.Context(), sc, o, time.Now()) {
		return nil, false, nil
	}
	body := preRead
	if body == nil {
		b, rerr := io.ReadAll(io.LimitReader(r.Body, maxCommitJSONBytes+1))
		if rerr != nil {
			return nil, true, fmt.Errorf("forward_read_failed: %w", rerr)
		}
		if len(b) > maxCommitJSONBytes {
			return nil, true, errForwardTooLarge
		}
		body = b
	}
	client := s.forwardHTTPClient()
	// send performs one forwarding attempt to the given owner address.
	send := func(hint ownerclient.Hint) (*http.Response, error) {
		target := ownerclient.OwnerURL(hint) + r.URL.RequestURI()
		if isAdminForward(r.Context()) && r.URL.Path == "/v1/control/apps" {
			addr := s.adminAddressFor(cell.Owner{Address: hint.Address})
			if hint.Address == o.Address {
				addr = s.adminAddressFor(o)
			}
			if addr == "" {
				return nil, fmt.Errorf("owner admin unavailable")
			}
			target = adminBaseURL(addr) + r.URL.RequestURI()
		}
		req, err := http.NewRequestWithContext(r.Context(), r.Method, target, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		for k, vs := range r.Header {
			if isHopHeader(k) || strings.EqualFold(k, "x-cellhive-internal-token") || strings.EqualFold(k, ownerclient.ForwardedHeader) {
				continue
			}
			for _, v := range vs {
				req.Header.Add(k, v)
			}
		}
		if req.Header.Get("Authorization") == "" {
			if err := s.setInternalAuthorization(req, "internal"); err != nil {
				return nil, err
			}
		}
		req.Header.Set(ownerclient.ForwardedHeader, "1")
		return client.Do(req)
	}
	// At most one retry, and only for failures that provably did not run the
	// request on the owner (ADR-120, mirroring celld's routing taxonomy):
	//   - the connection was never established (no bytes reached the owner), or
	//   - the owner answered 409 (it no longer owns the cell; nothing ran).
	// Any other failure is ambiguous and is surfaced as-is, preserving
	// at-most-once execution.
	resp, err := send(ownerclient.Hint{Address: o.Address})
	for tries := 1; ; tries++ {
		if err != nil {
			if tries == 1 && isDialError(err) {
				if hint, ok := s.refreshOwner(r, sc); ok {
					resp, err = send(hint)
					continue
				}
			}
			return nil, true, err
		}
		if resp.StatusCode == http.StatusConflict && tries == 1 {
			resp.Body.Close()
			if hint, ok := s.refreshOwner(r, sc); ok {
				resp, err = send(hint)
				continue
			}
		}
		break
	}
	return resp, true, nil
}

// fetchViaOwner forwards a read to the scope owner and hands the response back
// to the caller (instead of proxying it to the client) so the caller can filter
// or decorate it under its own authorization.
func (s *Server) fetchViaOwner(r *http.Request, sc cell.Scope) (*http.Response, bool, error) {
	return s.forwardTo(r, sc, nil)
}

// claimForRead establishes an authoritative local copy before a read path
// that must filter the owner's response locally (for example app listing).
func (s *Server) claimForRead(ctx context.Context, sc cell.Scope) error {
	if s.Owner == nil {
		return nil
	}
	o, _, err := s.Owner.Resolve(ctx, sc)
	if err == nil && s.ownerLive(ctx, o, time.Now()) {
		if o.Node == s.Cfg.NodeID && o.Session != s.Owner.Session {
			return owner.ErrNotOwner
		}
		s.Owner.TrackLocal(sc, o)
		return nil
	}
	if err != nil && !errors.Is(err, owner.ErrUnowned) {
		return err
	}
	if err := s.invalidateStaleLocal(ctx, sc); err != nil {
		return err
	}
	_, err = s.Owner.Claim(ctx, sc, time.Now())
	if errors.Is(err, owner.ErrOwnerLive) {
		return nil
	}
	return err
}

type adminForwardKey struct{}

func withAdminForward(ctx context.Context) context.Context {
	return context.WithValue(ctx, adminForwardKey{}, true)
}

func isAdminForward(ctx context.Context) bool {
	v, _ := ctx.Value(adminForwardKey{}).(bool)
	return v
}

// forwardNonOwner chooses the owner's admin listener for control-plane admin
// requests. Data-plane requests keep the REST forwarding path.
func (s *Server) forwardNonOwner(w http.ResponseWriter, r *http.Request, sc cell.Scope, preRead []byte, admin bool) bool {
	// The caller already established that this node is not the live owner.
	// The transport loop guard alone returns false, which would incorrectly
	// admit the request to a stale local database. Reject before execution so
	// the original ingress may refresh its route once.
	if r.Header.Get(ownerclient.ForwardedHeader) != "" {
		writeErr(w, http.StatusConflict, "not_owner", "scope belongs to another owner")
		return true
	}
	var handled bool
	if admin {
		handled = s.forwardAdmin(w, r, sc, preRead)
	} else {
		handled = s.forwardIfNonOwner(w, r, sc, preRead)
	}
	if !handled {
		// A changed or unavailable route does not grant local ownership.
		writeErr(w, http.StatusConflict, "not_owner", "scope owner changed before forwarding")
	}
	return true
}

// forwardAdmin proxies an already-authenticated admin request to the owner's
// admin listener. It deliberately keeps the admin headers (token/JWT) intact:
// the owner must run its own adminAuth, rather than trusting the REST internal
// token. The request is sent once; admin bodies are not retried.
func (s *Server) forwardAdmin(w http.ResponseWriter, r *http.Request, sc cell.Scope, preRead []byte) bool {
	if r.Header.Get(ownerclient.ForwardedHeader) != "" {
		return false
	}
	if s.Owner == nil {
		return false
	}
	o, _, err := s.Owner.ResolveRoute(r.Context(), sc)
	if err != nil || o.Node == s.Cfg.NodeID || !s.routeLive(r.Context(), sc, o, time.Now()) {
		return false
	}
	addr := s.adminAddressFor(o)
	if addr == "" {
		writeErr(w, http.StatusServiceUnavailable, "admin_owner_unreachable", "owner has no admin address")
		return true
	}
	var body io.Reader = r.Body
	contentLength := r.ContentLength
	if preRead != nil {
		body = bytes.NewReader(preRead)
		contentLength = int64(len(preRead))
	}
	req, err := http.NewRequestWithContext(r.Context(), r.Method, adminBaseURL(addr)+r.URL.RequestURI(), body)
	if err != nil {
		writeErr(w, http.StatusBadGateway, "admin_forward_failed", err.Error())
		return true
	}
	// The Registry gateway validates its public virtual host on every hop.
	if s.Cfg.SandboxRegistryHost != "" && strings.HasPrefix(r.URL.Path, "/v2/") {
		req.Host = r.Host
	}
	req.ContentLength = contentLength
	for k, vs := range r.Header {
		if isHopHeader(k) || strings.EqualFold(k, "x-cellhive-internal-token") || strings.EqualFold(k, ownerclient.ForwardedHeader) {
			continue
		}
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
	req.Header.Set(ownerclient.ForwardedHeader, "1")
	client := s.forwardHTTPClient()
	dashboard := strings.HasPrefix(r.URL.Path, dashboardPath)
	if dashboard {
		clientWithoutRedirect := *client
		clientWithoutRedirect.CheckRedirect = func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}
		client = &clientWithoutRedirect
	}
	if r.Method == http.MethodPost && r.URL.Path == "/v1/control/cell/import" {
		transferClient := *client
		transferClient.Timeout = 30 * time.Minute
		client = &transferClient
	}
	resp, err := client.Do(req)
	if err != nil {
		writeErr(w, http.StatusBadGateway, "admin_forward_failed", err.Error())
		return true
	}
	defer resp.Body.Close()
	if dashboard && dashboardOwnerUnavailable(w, resp) {
		return true
	}
	copyForwardResponse(w, resp)
	return true
}

func (s *Server) adminAddressFor(o cell.Owner) string {
	if addr := strings.TrimSpace(o.AdminAddress); addr != "" {
		return addr
	}
	// Compatibility with owner records written before AdminAddress existed
	// (and with test fixtures): derive host from the REST advertise address and
	// use the configured local admin port. New claims/renewals write the field.
	host := ""
	if u, uerr := url.Parse(o.Address); uerr == nil && u.Hostname() != "" {
		host = u.Hostname()
	} else if h, _, herr := net.SplitHostPort(o.Address); herr == nil {
		host = h
	}
	if host == "" {
		return ""
	}
	port := "8082"
	if _, p, perr := net.SplitHostPort(s.Cfg.AdminAddr); perr == nil && p != "" {
		port = p
	}
	return net.JoinHostPort(host, port)
}

func adminBaseURL(addr string) string {
	if strings.HasPrefix(addr, "http://") || strings.HasPrefix(addr, "https://") {
		return strings.TrimRight(addr, "/")
	}
	return "http://" + strings.TrimRight(addr, "/")
}

func copyForwardResponse(w http.ResponseWriter, resp *http.Response) {
	for k, vs := range resp.Header {
		if isHopHeader(k) {
			continue
		}
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	if _, err := io.Copy(w, resp.Body); err != nil {
		// Headers are already committed; abort rather than report a clean EOF.
		panic(http.ErrAbortHandler)
	}
}

func (s *Server) forwardIfNonOwner(w http.ResponseWriter, r *http.Request, sc cell.Scope, preRead []byte) bool {
	resp, forwarded, err := s.forwardTo(r, sc, preRead)
	if !forwarded {
		return false
	}
	if err != nil {
		if errors.Is(err, errForwardTooLarge) {
			writeErr(w, http.StatusRequestEntityTooLarge, "body_too_large", "request exceeds forward cap")
			return true
		}
		writeErr(w, http.StatusBadGateway, "forward_failed", err.Error())
		return true
	}
	defer resp.Body.Close()
	copyForwardResponse(w, resp)
	return true
}

func isHopHeader(k string) bool {
	switch strings.ToLower(k) {
	case "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
		"te", "trailer", "transfer-encoding", "upgrade", "content-length", "host":
		return true
	}
	return false
}

// requireOwnerEpoch enforces the epoch fence for a scope.
func (s *Server) requireOwnerEpoch(ctx context.Context, sc cell.Scope, epoch uint64) error {
	o, _, err := s.Owner.ResolveRoute(ctx, sc)
	if err != nil {
		return err
	}
	if o.Node != s.Cfg.NodeID {
		return owner.ErrNotOwner
	}
	if o.Epoch != epoch {
		return owner.ErrEpochMismatch
	}
	return nil
}

func mapOwnerErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, owner.ErrUnowned):
		writeErr(w, http.StatusConflict, "unowned", "no owner record")
	case errors.Is(err, owner.ErrNotOwner):
		writeErr(w, http.StatusConflict, "not_owner", "this node is not the scope owner")
	case errors.Is(err, owner.ErrEpochMismatch):
		writeErr(w, http.StatusConflict, "epoch_mismatch", "ownership moved")
	default:
		writeErr(w, http.StatusInternalServerError, "internal_error", err.Error())
	}
}

func (s *Server) handleAppend(w http.ResponseWriter, r *http.Request) {
	sc, err := cell.ParseScope(r.URL.Query().Get("scope"))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_scope", err.Error())
		return
	}
	epoch, err := strconv.ParseUint(r.URL.Query().Get("epoch"), 10, 64)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_epoch", err.Error())
		return
	}
	if s.forwardIfNonOwner(w, r, sc, nil) {
		return
	}
	if err := s.requireOwnerEpoch(r.Context(), sc, epoch); err != nil {
		mapOwnerErr(w, err)
		return
	}
	seg, err := io.ReadAll(io.LimitReader(r.Body, maxSegmentBytes+1))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "read_failed", err.Error())
		return
	}
	if len(seg) > maxSegmentBytes {
		writeErr(w, http.StatusRequestEntityTooLarge, "segment_too_large", "segment exceeds cap")
		return
	}
	key, etag, err := s.Replica.Append(r.Context(), sc, epoch, seg)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "append_failed", err.Error())
		return
	}
	s.appends.Add(1)
	writeJSON(w, http.StatusOK, map[string]any{"key": key, "etag": etag})
}

func (s *Server) handleListSegments(w http.ResponseWriter, r *http.Request) {
	sc, err := cell.ParseScope(r.URL.Query().Get("scope"))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_scope", err.Error())
		return
	}
	epoch, err := strconv.ParseUint(r.URL.Query().Get("epoch"), 10, 64)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_epoch", err.Error())
		return
	}
	var keys []string
	if r.URL.Query().Get("chain") == "1" {
		keys, err = s.Replica.RestoreChainKeys(r.Context(), sc, epoch)
	} else {
		keys, err = s.Replica.ListSegments(r.Context(), sc, epoch)
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "list_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"keys": keys})
}

func (s *Server) handleReadSegment(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Query().Get("key")
	if err := replica.ValidateKey(key, "cells/"); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_key", err.Error())
		return
	}
	objects := objectstore.NewOwned(s.Bucket, objectstore.PrefixCells, objectstore.OwnerReplica)
	if r.Method == http.MethodHead {
		size, tag, err := objects.Stat(r.Context(), key)
		if err != nil {
			if errors.Is(err, bucket.ErrNotFound) {
				writeErr(w, http.StatusNotFound, "segment_not_found", "no such segment")
			} else {
				writeErr(w, http.StatusInternalServerError, "stat_failed", err.Error())
			}
			return
		}
		w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
		w.Header().Set("ETag", strconv.Quote(tag))
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		return
	}
	// Optional single-range read: `Range: bytes=<off>-<endInclusive>`. A paged
	// cold restore fetches exactly the pages it needs (ADR-084).
	if rng := r.Header.Get("range"); strings.HasPrefix(rng, "bytes=") {
		off, end, rerr := parseByteRange(strings.TrimPrefix(rng, "bytes="))
		if rerr != nil {
			writeErr(w, http.StatusBadRequest, "bad_range", rerr.Error())
			return
		}
		data, tag, err := objects.RangedGet(r.Context(), key, int64(off), int64(end-off+1))
		if err != nil {
			if errors.Is(err, bucket.ErrNotFound) {
				writeErr(w, http.StatusNotFound, "segment_not_found", "no such segment")
				return
			}
			writeErr(w, http.StatusInternalServerError, "read_failed", err.Error())
			return
		}
		s.segments.Add(1)
		w.Header().Set("ETag", strconv.Quote(tag))
		w.Header().Set("content-type", "application/octet-stream")
		w.Header().Set("content-range", fmt.Sprintf("bytes %d-%d/*", off, off+uint64(len(data))-1))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(data)
		return
	}
	data, err := s.Replica.ReadSegment(r.Context(), key)
	if err != nil {
		if errors.Is(err, bucket.ErrNotFound) {
			writeErr(w, http.StatusNotFound, "segment_not_found", "no such segment")
			return
		}
		writeErr(w, http.StatusInternalServerError, "read_failed", err.Error())
		return
	}
	s.segments.Add(1)
	w.Header().Set("content-type", "application/octet-stream")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

// supervisorBlobPrefix scopes the internal blob endpoints to supervisor metadata
// so they cannot touch cell segments (ADR-084).
const supervisorBlobPrefix = objectstore.PrefixSupervisor

// handleGetBlob serves a raw supervisor blob (capture manifest, sidecars) so a
// credential-free do-supervisor can restore through cell-agent. Key safety is
// enforced by objectstore.Objects, shared with bundles/assets.
func (s *Server) handleGetBlob(w http.ResponseWriter, r *http.Request) {
	st := s.supervisorBlobs()
	if st == nil {
		writeErr(w, http.StatusServiceUnavailable, "no_bucket", "object store not configured")
		return
	}
	data, err := st.Get(r.Context(), r.URL.Query().Get("key"))
	if err != nil {
		switch {
		case errors.Is(err, objectstore.ErrBadKey):
			writeErr(w, http.StatusBadRequest, "invalid_key", "key must be under "+supervisorBlobPrefix)
		case errors.Is(err, bucket.ErrNotFound):
			writeErr(w, http.StatusNotFound, "blob_not_found", "no such blob")
		default:
			writeErr(w, http.StatusInternalServerError, "read_failed", err.Error())
		}
		return
	}
	w.Header().Set("content-type", "application/octet-stream")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

// handlePutBlob stores a raw supervisor blob. Operator/diagnostic sizing only.
func (s *Server) handlePutBlob(w http.ResponseWriter, r *http.Request) {
	st := s.supervisorBlobs()
	if st == nil {
		writeErr(w, http.StatusServiceUnavailable, "no_bucket", "object store not configured")
		return
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, maxArtifactBytes+1))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "read_failed", err.Error())
		return
	}
	if len(data) > maxArtifactBytes {
		writeErr(w, http.StatusRequestEntityTooLarge, "too_large", "blob exceeds cap")
		return
	}
	if _, err := st.Put(r.Context(), r.URL.Query().Get("key"), data); err != nil {
		if errors.Is(err, objectstore.ErrBadKey) {
			writeErr(w, http.StatusBadRequest, "invalid_key", "key must be under "+supervisorBlobPrefix)
			return
		}
		writeErr(w, http.StatusInternalServerError, "write_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

// parseByteRange parses "off-end" (inclusive) from a single-range header.
func parseByteRange(v string) (uint64, uint64, error) {
	lo, hi, ok := strings.Cut(v, "-")
	if !ok {
		return 0, 0, fmt.Errorf("missing '-'")
	}
	off, err := strconv.ParseUint(strings.TrimSpace(lo), 10, 32)
	if err != nil {
		return 0, 0, fmt.Errorf("bad offset: %v", err)
	}
	end, err := strconv.ParseUint(strings.TrimSpace(hi), 10, 32)
	if err != nil {
		return 0, 0, fmt.Errorf("bad end: %v", err)
	}
	if end < off {
		return 0, 0, fmt.Errorf("end before offset")
	}
	return off, end, nil
}

// handlePeerAppend is the follower side: fsync a replicated segment to the spool.
func (s *Server) handlePeerAppend(w http.ResponseWriter, r *http.Request) {
	sc, err := cell.ParseScope(r.URL.Query().Get("scope"))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_scope", err.Error())
		return
	}
	epoch, err := strconv.ParseUint(r.URL.Query().Get("epoch"), 10, 64)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_epoch", err.Error())
		return
	}
	if s.Spool == nil {
		writeErr(w, http.StatusServiceUnavailable, "no_spool", "follower spool not configured")
		return
	}
	seg, err := io.ReadAll(io.LimitReader(r.Body, maxSegmentBytes+1))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "read_failed", err.Error())
		return
	}
	if len(seg) > maxSegmentBytes {
		writeErr(w, http.StatusRequestEntityTooLarge, "segment_too_large", "segment exceeds cap")
		return
	}
	// Group commit: concurrent appends are coalesced into one log write and one
	// fsync by the follower-side batcher; each caller waits for that fsync.
	if s.PeerUploader != nil && r.Header.Get("x-cellhive-owner-session") == "" {
		if err := s.PeerUploader.EnqueueWait(r.Context(), sc, epoch, seg); err != nil {
			writeErr(w, http.StatusInternalServerError, "spool_failed", err.Error())
			return
		}
		s.peerRecvBytes.Add(int64(len(seg)))
		writeJSON(w, http.StatusOK, map[string]any{"status": "fsynced"})
		return
	}
	p, _, err := s.Spool.AppendBatchSession(r.Context(), r.Header.Get("x-cellhive-owner-session"), sc, epoch, [][]byte{seg})
	if err != nil {
		s.reportPeerCapacity(r, sc, epoch, 1, err)
		writeErr(w, http.StatusBadRequest, "spool_failed", err.Error())
		return
	}
	if r.Header.Get("x-cellhive-owner-session") != "" {
		w.Header().Set(peer.SessionProtocolHeader, nodelog.ProtoVersionSession)
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "fsynced", "path": p})
}

// replicate sends a committed segment to the followers. When a shipper is
// configured it group-commits concurrent commits into one framed batch per
// follower set (fleet log group commit); otherwise it falls back to per-segment
// replication.
func (s *Server) replicate(ctx context.Context, followers []string, sc cell.Scope, epoch uint64, seg []byte) (string, error) {
	if s.PeerShipper != nil {
		return s.PeerShipper.Ship(ctx, followers, sc, epoch, seg)
	}
	return s.PeerMgr.Replicate(ctx, followers, sc, epoch, seg)
}

// handlePeerAppendBatch is the follower side of fleet group commit: it fsyncs a
// whole framed batch of segments with a single log write + fsync.
func (s *Server) handlePeerAppendBatch(w http.ResponseWriter, r *http.Request) {
	sc, err := cell.ParseScope(r.URL.Query().Get("scope"))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_scope", err.Error())
		return
	}
	epoch, err := strconv.ParseUint(r.URL.Query().Get("epoch"), 10, 64)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_epoch", err.Error())
		return
	}
	if s.Spool == nil {
		writeErr(w, http.StatusServiceUnavailable, "no_spool", "follower spool not configured")
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBatchBytes+1))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "read_failed", err.Error())
		return
	}
	if len(body) > maxBatchBytes {
		writeErr(w, http.StatusRequestEntityTooLarge, "batch_too_large", "batch exceeds cap")
		return
	}
	segments := peer.DecodeFrames(body)
	if len(segments) == 0 {
		writeErr(w, http.StatusBadRequest, "empty_batch", "no framed segments")
		return
	}
	for _, seg := range segments {
		if len(seg) > maxSegmentBytes {
			writeErr(w, http.StatusRequestEntityTooLarge, "segment_too_large", "segment exceeds cap")
			return
		}
	}
	if _, _, err := s.Spool.AppendBatchSession(r.Context(), r.Header.Get("x-cellhive-owner-session"), sc, epoch, segments); err != nil {
		s.reportPeerCapacity(r, sc, epoch, 1, err)
		writeErr(w, http.StatusBadRequest, "spool_failed", err.Error())
		return
	}
	s.peerRecvBytes.Add(int64(len(body)))
	if r.Header.Get("x-cellhive-owner-session") != "" {
		w.Header().Set(peer.SessionProtocolHeader, nodelog.ProtoVersionSession)
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "fsynced", "count": len(segments)})
}

// handlePeerStream upgrades HTTP to a celld-style persistent binary stream.
// Each frame carries one scope/epoch batch; one ack byte follows its fsync.
func (s *Server) handlePeerStream(w http.ResponseWriter, r *http.Request) {
	if s.Spool == nil {
		writeErr(w, http.StatusServiceUnavailable, "no_spool", "follower spool not configured")
		return
	}
	if !strings.EqualFold(r.Header.Get("Upgrade"), peer.StreamProtocol) {
		writeErr(w, http.StatusBadRequest, "bad_upgrade", "peer stream upgrade required")
		return
	}
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		writeErr(w, http.StatusInternalServerError, "no_hijacker", "response writer does not support hijack")
		return
	}
	conn, rw, err := hijacker.Hijack()
	if err != nil {
		return
	}
	defer conn.Close()
	if _, err := fmt.Fprintf(rw, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: %s\r\nX-Cellhive-Target-Node: %s\r\nX-Cellhive-Target-Instance: %s\r\n\r\n", peer.StreamProtocol, w.Header().Get(peer.TargetNodeHeader), w.Header().Get(peer.TargetInstanceHeader)); err != nil {
		return
	}
	if err := rw.Flush(); err != nil {
		return
	}
	const (
		maxStreamCommitFrames = 64
		maxStreamCommitBytes  = 1 << 20
	)
	reader := bufio.NewReaderSize(rw.Reader, maxStreamCommitBytes)
	for {
		frames, err := peer.DecodeBatchFrames(reader, maxStreamCommitFrames, maxStreamCommitBytes)
		if err != nil {
			return
		}
		appends := make([]peer.SessionAppend, len(frames))
		n := 0
		for i, frame := range frames {
			appends[i] = peer.SessionAppend{Scope: frame.Scope, Epoch: frame.Epoch, Segments: frame.Segments}
			for _, seg := range frame.Segments {
				n += len(seg)
			}
		}
		session := r.Header.Get("x-cellhive-owner-session")
		if session != "" {
			_, err = s.Spool.AppendSessionGroup(r.Context(), session, appends)
		} else {
			for _, frame := range frames {
				if _, _, err = s.Spool.AppendBatchSession(r.Context(), "", frame.Scope, frame.Epoch, frame.Segments); err != nil {
					break
				}
			}
		}
		ack := byte(1)
		if err != nil {
			s.reportPeerCapacity(r, frames[0].Scope, frames[0].Epoch, len(frames), err)
			ack = 0
		} else {
			s.peerRecvBytes.Add(int64(n))
		}
		for range frames {
			if err := rw.WriteByte(ack); err != nil {
				return
			}
		}
		if err := rw.Flush(); err != nil {
			return
		}
	}
}

func (s *Server) reportPeerCapacity(r *http.Request, firstScope cell.Scope, firstEpoch uint64, frames int, err error) {
	if !errors.Is(err, peer.ErrSessionCapacity) {
		return
	}
	s.peerCapacityRejects.Add(uint64(frames))
	now := time.Now().Unix()
	last := s.peerCapacityWarnedAt.Load()
	if s.Log != nil && now-last >= 60 && s.peerCapacityWarnedAt.CompareAndSwap(last, now) {
		s.Log.Warn("peer session append rejected", "reason", "session_capacity",
			"session", r.Header.Get("x-cellhive-owner-session"), "first_scope", firstScope.String(),
			"first_epoch", firstEpoch, "frames", frames, "err", err)
	}
}

// handlePeerHeld is the follower side of recovery: it lists every segment the
// follower currently holds so a new owner can collect acknowledged writes.
func (s *Server) handlePeerHeld(w http.ResponseWriter, _ *http.Request) {
	if s.Spool == nil {
		writeErr(w, http.StatusServiceUnavailable, "no_spool", "follower spool not configured")
		return
	}
	held, err := s.Spool.Held()
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "held_failed", err.Error())
		return
	}
	type wireSeg struct {
		Scope   string `json:"scope"`
		Epoch   uint64 `json:"epoch"`
		Segment string `json:"segment"`
	}
	out := make([]wireSeg, 0, len(held))
	for _, h := range held {
		out = append(out, wireSeg{Scope: h.Scope, Epoch: h.Epoch, Segment: base64.StdEncoding.EncodeToString(h.Segment)})
	}
	writeJSON(w, http.StatusOK, map[string]any{"segments": out})
}

func (s *Server) handlePeerSeal(w http.ResponseWriter, r *http.Request) {
	if s.Spool == nil {
		writeErr(w, http.StatusServiceUnavailable, "no_spool", "follower spool not configured")
		return
	}
	session := r.URL.Query().Get("session")
	if session == "" {
		writeErr(w, http.StatusBadRequest, "session_required", "owner session is required")
		return
	}
	if !s.Spool.SessionExists(session) {
		writeErr(w, 409, "session_missing", "retained session log is missing")
		return
	}
	final, err := s.Spool.Seal(session)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "seal_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"final": final})
}

func (s *Server) handlePeerTail(w http.ResponseWriter, r *http.Request) {
	s.writePeerTail(w, r, false)
}

func (s *Server) handlePeerHead(w http.ResponseWriter, r *http.Request) {
	if s.Spool == nil {
		writeErr(w, http.StatusServiceUnavailable, "no_spool", "follower spool not configured")
		return
	}
	session := r.URL.Query().Get("session")
	if session == "" {
		writeErr(w, http.StatusBadRequest, "session_required", "owner session is required")
		return
	}
	final, err := s.Spool.Head(session)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "head_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"final": final})
}

func (s *Server) handlePeerTailOpen(w http.ResponseWriter, r *http.Request) {
	s.writePeerTail(w, r, true)
}

func (s *Server) writePeerTail(w http.ResponseWriter, r *http.Request, open bool) {
	if s.Spool == nil {
		writeErr(w, http.StatusServiceUnavailable, "no_spool", "follower spool not configured")
		return
	}
	session := r.URL.Query().Get("session")
	after, err := strconv.ParseUint(r.URL.Query().Get("after"), 10, 64)
	if session == "" || err != nil {
		writeErr(w, http.StatusBadRequest, "bad_tail_request", "session and numeric after are required")
		return
	}
	const (
		maxTailFragments = 256
		maxTailRawBytes  = 48 << 20
	)
	var fragments []peer.SessionFragment
	var next uint64
	var offset int64
	if open {
		final, ferr := strconv.ParseUint(r.URL.Query().Get("final"), 10, 64)
		if ferr != nil {
			writeErr(w, http.StatusBadRequest, "bad_final", "numeric final is required")
			return
		}
		scope := r.URL.Query().Get("scope")
		offset, ferr = strconv.ParseInt(r.URL.Query().Get("offset"), 10, 64)
		if scope == "" || ferr != nil || offset < 0 || after > final || (after == 0 && offset != 0) || (after > 0 && offset == 0) {
			writeErr(w, http.StatusBadRequest, "bad_tail_request", "scope, valid offset and ordered sequence are required")
			return
		}
		fragments, next, offset, err = s.Spool.TailScopePage(session, scope, after, final, offset, maxTailFragments, maxTailRawBytes)
	} else {
		fragments, err = s.Spool.TailPage(session, after, maxTailFragments, maxTailRawBytes)
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "tail_failed", err.Error())
		return
	}
	type wireFragment struct {
		BucketCovered bool     `json:"bucket_covered,omitempty"`
		Sequence      uint64   `json:"sequence"`
		Scope         string   `json:"scope"`
		Epoch         uint64   `json:"epoch"`
		Segments      []string `json:"segments"`
	}
	out := make([]wireFragment, 0, len(fragments))
	for _, fragment := range fragments {
		wire := wireFragment{BucketCovered: fragment.BucketCovered, Sequence: fragment.Sequence, Scope: fragment.Scope, Epoch: fragment.Epoch}
		for _, segment := range fragment.Segments {
			wire.Segments = append(wire.Segments, base64.StdEncoding.EncodeToString(segment))
		}
		out = append(out, wire)
	}
	if open {
		writeJSON(w, http.StatusOK, map[string]any{"fragments": out, "next": next, "offset": offset})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"fragments": out})
}

func (s *Server) handlePeerSessionDelete(w http.ResponseWriter, r *http.Request) {
	if s.Spool == nil {
		writeErr(w, http.StatusServiceUnavailable, "no_spool", "follower spool not configured")
		return
	}
	session := r.URL.Query().Get("session")
	if session == "" {
		writeErr(w, http.StatusBadRequest, "session_required", "owner session is required")
		return
	}
	if err := s.Spool.Reclaim(session); err != nil {
		writeErr(w, http.StatusConflict, "reclaim_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "reclaimed"})
}

type timerUpsertReq struct {
	Scope      string `json:"scope"`
	DueAtMs    int64  `json:"due_ms"`
	Kind       string `json:"kind"`
	Occurrence string `json:"occurrence"`
}

// handleTimerUpsert stores a unified timer in its owning cell's SQLite and
// registers the scope for local due dispatch (docs/timers-and-dispatch.md).
func (s *Server) handleTimerUpsert(w http.ResponseWriter, r *http.Request) {
	if s.OpenTimer == nil {
		writeErr(w, http.StatusServiceUnavailable, "no_timers", "timer store not configured")
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "read_failed", err.Error())
		return
	}
	var req timerUpsertReq
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &req); err != nil {
			writeErr(w, http.StatusBadRequest, "bad_json", err.Error())
			return
		}
	}
	sc, err := cell.ParseScope(req.Scope)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_scope", err.Error())
		return
	}
	if err := s.PrepareResourceAccess(r.Context(), sc); err != nil {
		s.captureErr(w, err, "resource_unavailable")
		return
	}
	if s.forwardOrClaim(w, r, sc, raw) {
		return
	}
	if s.Store != nil {
		end, err := s.BeginResourceRequest(r.Context(), sc)
		if err != nil {
			s.captureErr(w, err, "request_gate_failed")
			return
		}
		defer end()
	}
	t := timer.New(req.DueAtMs, timer.Kind(req.Kind), sc.String(), req.Occurrence)
	if !t.Kind.Valid() {
		writeErr(w, http.StatusBadRequest, "invalid_kind", "unknown timer kind")
		return
	}
	st, err := s.OpenTimer(r.Context(), sc)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "open_failed", err.Error())
		return
	}
	if err := s.capturedWrite(r.Context(), sc, func() error { return st.Upsert(r.Context(), t) }); err != nil {
		writeErr(w, http.StatusInternalServerError, "upsert_failed", err.Error())
		return
	}
	if s.Timers != nil {
		s.Timers.Arm(sc.String(), t.DueAtMs)
	}
	writeJSON(w, http.StatusOK, map[string]any{"token": t.Token})
}

// gateKey is the eviction gate key for a binding request: the cell scope when
// known (per cell), else the namespace. For KV the cell is
// <ns>/__kv__/<binding id>; for D1/queue/workflow the id comes from the request
// query. bindingInfo is cached, so the KV lookup is not extra I/O.
func (s *Server) gateKey(ctx context.Context, kind, ns, name string, q url.Values) string {
	switch kind {
	case "kv":
		if sc, err := s.kvScopeFor(ctx, ns, name); err == nil {
			return sc.String()
		}
	case "d1":
		if db := q.Get("db"); db != "" {
			return d1.Scope(ns, db).String()
		}
	case "queue":
		if n := q.Get("queue"); n != "" {
			return queue.Scope(ns, n).String()
		}
	case "workflow":
		if n := q.Get("workflow"); n != "" {
			return workflow.Scope(ns, n).String()
		}
	}
	return "ns:" + ns
}

// kvScopeFor resolves the KV cell for a binding: <ns>/__kv__/<id>. The id comes
// from the binding declaration; it may be a full cell scope string (a resource's
// scope, e.g. "acme/__kv__/main") or a bare id (a worker binding's id). There is
// no default fallback: a missing id is an error, and a declared scope must stay
// inside the request namespace (the app namespace is the isolation boundary).
func (s *Server) kvScopeFor(ctx context.Context, ns, name string) (cell.Scope, error) {
	if ns == "" || name == "" {
		return cell.Scope{}, errBindingNotRegistered
	}
	if s.Control == nil {
		return cell.Scope{}, errKVIDRequired
	}
	ref := ""
	if resolved, ok := ctx.Value(ctxResolvedResource).(string); ok && resolved != "" {
		ref = resolved
	} else if pinned, ok := ctx.Value(ctxPinnedKV).(scopedtoken.Claims); ok && pinned.Namespace == ns && pinned.Name == name {
		ref = pinned.Resource
	} else {
		_, resolved, err := s.bindingInfo(ctx, ns, "kv", name)
		if err != nil {
			return cell.Scope{}, err
		}
		ref = resolved
	}
	if ref == "" {
		return cell.Scope{}, errKVIDRequired
	}
	if sc, perr := cell.ParseScope(ref); perr == nil {
		if sc.Namespace != ns || sc.Class != "__kv__" {
			return cell.Scope{}, errKVIDRequired
		}
		return sc, nil
	}
	if strings.Contains(ref, "/") {
		return cell.Scope{}, errKVIDRequired
	}
	return cell.Scope{Namespace: ns, Class: "__kv__", ID: ref}, nil
}

// kvScope resolves the KV cell for a request from the authorized binding.
func (s *Server) kvScope(r *http.Request) (cell.Scope, error) {
	return s.kvScopeFor(r.Context(), s.scopeNS(r), s.scopeName(r))
}

var (
	errBindingNotRegistered = errors.New("binding is not declared for this namespace")
	errKVIDRequired         = errors.New("kv binding id is required (kv_namespaces[].id or resource scope)")
)

func kvScopeErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, errBindingNotRegistered):
		writeErr(w, http.StatusForbidden, "binding_not_registered", err.Error())
	case errors.Is(err, errKVIDRequired):
		writeErr(w, http.StatusBadRequest, "kv_id_required", err.Error())
	default:
		writeErr(w, http.StatusInternalServerError, "kv_scope_failed", err.Error())
	}
}

// pinNSMW pins the request's namespace from the "ns" query parameter for the
// duration of the request, so a cell eviction cannot close a cell in use.
func (s *Server) pinNSMW(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		if s.Store != nil {
			if ns := r.URL.Query().Get("ns"); ns != "" {
				if sc, ok := s.gateScope(ctx, "workflow", ns, "", r.URL.Query()); ok {
					if err := s.invalidateStaleLocal(ctx, sc); err != nil {
						writeErr(w, 503, "local_invalidation_failed", err.Error())
						return
					}
					ctx = context.WithValue(ctx, ctxScopePreInvalidated, sc.String())
				}
				end, err := s.Store.BeginRequestContext(ctx, s.gateKey(ctx, "workflow", ns, "", r.URL.Query()))
				if err != nil {
					s.captureErr(w, err, "request_gate_failed")
					return
				}
				defer end()
			}
		}
		next(w, r.WithContext(ctx))
	}
}

// kvExpiry derives an absolute expiry (unix millis) from the expiration (unix
// seconds) or expiration_ttl (seconds from now) query parameter. ok is false
// when the parameter is outside the native API's valid range.
// KV limits (docs/bindings.md): a key is at most 512 bytes, metadata at most
// 1 KiB, and an absolute expiration must be in the future. Values are capped
// at 25 MiB by the body reader in handleKVPut. Native expirationTtl permits
// positive seconds; Cloudflare compatibility handlers enforce their own floor.
const (
	kvMaxKeyBytes      = 512
	kvMaxMetadataBytes = 1024
)

var (
	errKVKeyTooLarge      = errors.New("a key is at most 512 bytes")
	errKVMetadataTooLarge = errors.New("metadata is at most 1024 bytes")
	errKVExpirationPast   = errors.New("expiration must be in the future")
	errKVExpirationBad    = errors.New("expiration/expiration_ttl must be a positive integer")
)

func kvKeyTooLarge(key string) bool { return len(key) > kvMaxKeyBytes }

// kvExpiry validates and converts the expiration/expiration_ttl query values
// (seconds, as the KV binding sends them) to an absolute millisecond deadline.
func kvExpiry(q url.Values, now time.Time) (int64, error) {
	if v := q.Get("expiration"); v != "" {
		sec, err := strconv.ParseInt(v, 10, 64)
		if err != nil || sec <= 0 {
			return 0, errKVExpirationBad
		}
		if sec > (1<<63-1)/1000 {
			return 0, errKVExpirationBad
		}
		ms := sec * 1000
		if ms <= now.UnixMilli() {
			return 0, errKVExpirationPast
		}
		return ms, nil
	}
	if v := q.Get("expiration_ttl"); v != "" {
		sec, err := strconv.ParseInt(v, 10, 64)
		if err != nil || sec < 1 || sec > int64((1<<63-1)/time.Second) {
			return 0, errKVExpirationBad
		}
		return now.Add(time.Duration(sec) * time.Second).UnixMilli(), nil
	}
	return 0, nil
}

// kvExpiryCovered reports whether an existing durable timer already fires at
// or before the cell's next KV expiry. It reads SQLite only; callers may take
// this fast path without the striped reconcile lock, so a slow timer/index
// update for one scope does not serialize unrelated TTL writes that hash to
// the same stripe.
func (s *Server) kvExpiryCovered(ctx context.Context, scope cell.Scope) (int64, bool) {
	c, err := s.Store.Cell(ctx, scope)
	if err != nil {
		return 0, false
	}
	next, err := c.NextExpiry(ctx)
	if err != nil || next == 0 {
		return 0, false
	}
	current, err := timer.NewStore(ctx, c)
	if err != nil {
		return 0, false
	}
	due, exists, err := current.KVExpiryDue(ctx)
	if err != nil || !exists || due <= 0 || due <= time.Now().UnixMilli() || due > next {
		return 0, false
	}
	return due, true
}

// syncKVExpiry reconciles the cell's durable timer with the earliest KV expiry.
// A persisted timer that is already early enough needs no bucket wake-index
// writes: firing early merely rechecks the cell and arms the next deadline.
func (s *Server) syncKVExpiry(ctx context.Context, scope cell.Scope) {
	if s.OpenTimer == nil || s.Timers == nil {
		return
	}
	if due, ok := s.kvExpiryCovered(ctx, scope); ok {
		s.Timers.Arm(scope.String(), due)
		return
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(scope.String()))
	mu := &s.kvExpiryMu[h.Sum32()%uint32(len(s.kvExpiryMu))]
	mu.Lock()
	defer mu.Unlock()

	c, err := s.Store.Cell(ctx, scope)
	if err != nil {
		return
	}
	next, err := c.NextExpiry(ctx)
	if err != nil {
		return
	}
	// Read the timer from the same SQLite cell, without OpenTimer's resource
	// fence and generation point reads. SQLite, not the process-local registry,
	// is the authority after a restart or owner change.
	current, err := timer.NewStore(ctx, c)
	if err != nil {
		return
	}
	currentDue, exists, err := current.KVExpiryDue(ctx)
	if err != nil {
		return
	}
	if next == 0 {
		if exists || currentDue > 0 {
			st, err := s.OpenTimer(ctx, scope)
			if err != nil || st.RemoveByOccurrence(ctx, string(timer.KindKVExpire)) != nil {
				return
			}
		}
		s.Timers.Remove(scope.String())
		return
	}
	// A due timer may already be in flight; the runner removes its token after
	// dispatch succeeds. Reusing it would leave a later KV expiry unscheduled.
	if exists && currentDue > time.Now().UnixMilli() && currentDue <= next {
		s.Timers.Arm(scope.String(), currentDue)
		return
	}
	st, err := s.OpenTimer(ctx, scope)
	if err != nil {
		return
	}
	if currentDue > 0 {
		if err := st.RemoveByOccurrence(ctx, string(timer.KindKVExpire)); err != nil {
			return
		}
	}
	t := timer.New(next, timer.KindKVExpire, scope.String(), string(timer.KindKVExpire))
	if err := st.Upsert(ctx, t); err != nil {
		return
	}
	s.Timers.Arm(scope.String(), next)
}

// handleKVExpire is the timer-driven cleanup for one KV cell: delete expired
// rows (captured, RPO=0) and re-arm or disarm the kv-expire timer.
func (s *Server) handleKVExpire(w http.ResponseWriter, r *http.Request) {
	if s.Store == nil {
		writeErr(w, http.StatusServiceUnavailable, "no_store", "cellstore not configured")
		return
	}
	sc, err := cell.ParseScope(r.URL.Query().Get("scope"))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_scope", err.Error())
		return
	}
	if sc.Class != "__kv__" {
		writeErr(w, 400, "invalid_scope", "KV expiry requires a KV cell")
		return
	}
	if err := s.PrepareResourceAccess(r.Context(), sc); err != nil {
		s.captureErr(w, err, "resource_unavailable")
		return
	}
	if s.forwardOrClaim(w, r, sc, nil) {
		return
	}
	end, err := s.BeginResourceRequest(r.Context(), sc)
	if err != nil {
		s.captureErr(w, err, "resource_unavailable")
		return
	}
	defer end()
	c, err := s.Store.Cell(r.Context(), sc)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "open_failed", err.Error())
		return
	}
	var deleted int
	var next int64
	err = s.capturedWrite(r.Context(), sc, func() error {
		var e error
		deleted, next, e = c.DeleteExpired(r.Context(), time.Now().UnixMilli())
		return e
	})
	if err != nil {
		s.captureErr(w, err, "expire_failed")
		return
	}
	s.syncKVExpiry(r.Context(), sc)
	writeJSON(w, http.StatusOK, map[string]any{"deleted": deleted, "next_ms": next})
}

func (s *Server) handleKVPut(w http.ResponseWriter, r *http.Request) {
	ns, key := s.scopeNS(r), r.URL.Query().Get("key")
	if ns == "" || key == "" {
		writeErr(w, http.StatusBadRequest, "invalid_arg", "ns and key are required")
		return
	}
	if kvKeyTooLarge(key) {
		writeErr(w, http.StatusBadRequest, "key_too_large", errKVKeyTooLarge.Error())
		return
	}
	if s.Store == nil {
		writeErr(w, http.StatusServiceUnavailable, "no_store", "cellstore not configured")
		return
	}
	scope, err := s.kvScope(r)
	if err != nil {
		kvScopeErr(w, err)
		return
	}
	// Query-only validation runs before the forward so a non-owner rejects locally.
	q := r.URL.Query()
	expiresMs, xerr := kvExpiry(q, time.Now())
	if xerr != nil {
		writeErr(w, http.StatusBadRequest, "bad_expiration", xerr.Error())
		return
	}
	var meta []byte
	if v := q.Get("metadata"); v != "" {
		meta, err = base64.StdEncoding.DecodeString(v)
		if err != nil {
			writeErr(w, http.StatusBadRequest, "bad_metadata", "metadata must be base64")
			return
		}
		if len(meta) > kvMaxMetadataBytes {
			writeErr(w, http.StatusBadRequest, "metadata_too_large", errKVMetadataTooLarge.Error())
			return
		}
	}
	// Gate before reading the body so a forward carries the caller's request.
	if s.forwardOrClaim(w, r, scope, nil) {
		return
	}
	val, err := io.ReadAll(io.LimitReader(r.Body, (25<<20)+1))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "read_failed", err.Error())
		return
	}
	if len(val) > 25<<20 {
		writeErr(w, http.StatusRequestEntityTooLarge, "value_too_large", "value exceeds 25 MiB")
		return
	}
	if s.ensureOrForward(w, r, scope, val) {
		return
	}
	// if_exists turns the put into an atomic existence-conditioned write
	// (ADR-182, the "onlyIf" semantics): absent = create-if-absent, present =
	// key must exist. The check and the write are one transaction; on a failed
	// condition the response is 200 {applied:false} (the platform layer
	// surfaces it as a boolean, not an error).
	var cond cellstore.PutTxCondition
	condParam := q.Get("if_exists")
	switch condParam {
	case "":
		cond = -1 // unconditional
	case "absent":
		cond = cellstore.CondAbsent
	case "present":
		cond = cellstore.CondPresent
	default:
		writeErr(w, http.StatusBadRequest, "bad_if_exists", `if_exists must be "absent" or "present"`)
		return
	}
	c, err := s.Store.Cell(r.Context(), scope)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "open_failed", err.Error())
		return
	}
	txid, err := s.capturedWriteTxID(r.Context(), scope, func() (uint64, error) {
		if condParam != "" {
			return c.PutTxIf(r.Context(), key, val, meta, expiresMs, cond)
		}
		return c.PutTxOpts(r.Context(), key, val, meta, expiresMs)
	})
	if errors.Is(err, cellstore.ErrConditionFailed) {
		// Condition not met: nothing written, nothing captured. The caller
		// gets a clean boolean instead of an error (platform adapters map
		// this to {applied:false}).
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "applied": false, "txid": txid})
		return
	}
	if err != nil {
		if errors.Is(err, cellcapture.ErrNotOwner) {
			writeErr(w, http.StatusServiceUnavailable, "not_owner", "this node does not own the cell")
			return
		}
		writeErr(w, http.StatusInternalServerError, "put_failed", err.Error())
		return
	}
	if expiresMs > 0 {
		s.syncKVExpiry(r.Context(), scope)
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "applied": true, "txid": txid})
}

// handleKVIncr atomically adds the "by" query value (default 1; may be
// negative) to a key's signed integer value, creating the key at the delta
// when missing. The read-add-write runs in one captured transaction, so
// concurrent incrementers serialize per cell. The response carries the new
// value and the cell txid; value_i64 is a lossless decimal string for JS clients.
// An optional if_exists performs the increment only
// when the key's existence state satisfies the condition (absent/present;
// a failed condition yields 200 {applied:false}); optional
// expiration/expiration_ttl/metadata follow the put semantics (a refreshed
// expiry applies only when the increment commits).
func (s *Server) handleKVIncr(w http.ResponseWriter, r *http.Request) {
	ns, key := s.scopeNS(r), r.URL.Query().Get("key")
	if ns == "" || key == "" {
		writeErr(w, http.StatusBadRequest, "invalid_arg", "ns and key are required")
		return
	}
	if kvKeyTooLarge(key) {
		writeErr(w, http.StatusBadRequest, "key_too_large", errKVKeyTooLarge.Error())
		return
	}
	if s.Store == nil {
		writeErr(w, http.StatusServiceUnavailable, "no_store", "cellstore not configured")
		return
	}
	scope, err := s.kvScope(r)
	if err != nil {
		kvScopeErr(w, err)
		return
	}
	q := r.URL.Query()
	expiresMs, xerr := kvExpiry(q, time.Now())
	if xerr != nil {
		writeErr(w, http.StatusBadRequest, "bad_expiration", xerr.Error())
		return
	}
	var by int64 = 1
	if v := q.Get("by"); v != "" {
		n, perr := strconv.ParseInt(v, 10, 64)
		if perr != nil {
			writeErr(w, http.StatusBadRequest, "bad_by", "by must be an integer")
			return
		}
		by = n
	}
	var meta []byte
	if v := q.Get("metadata"); v != "" {
		meta, err = base64.StdEncoding.DecodeString(v)
		if err != nil {
			writeErr(w, http.StatusBadRequest, "bad_metadata", "metadata must be base64")
			return
		}
		if len(meta) > kvMaxMetadataBytes {
			writeErr(w, http.StatusRequestEntityTooLarge, "metadata_too_large", errKVMetadataTooLarge.Error())
			return
		}
	}
	// Gate before any write so a non-owner forwards the caller's request.
	if s.forwardOrClaim(w, r, scope, nil) {
		return
	}
	if s.ensureOrForward(w, r, scope, nil) {
		return
	}
	c, err := s.Store.Cell(r.Context(), scope)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "open_failed", err.Error())
		return
	}
	var (
		next int64
		txid uint64
	)
	if v := q.Get("if_exists"); v != "" {
		var cond cellstore.PutTxCondition
		switch v {
		case "absent":
			cond = cellstore.CondAbsent
		case "present":
			cond = cellstore.CondPresent
		default:
			writeErr(w, http.StatusBadRequest, "bad_if_exists", `if_exists must be "absent" or "present"`)
			return
		}
		// Condition-guarded increment: verify the key's existence and apply
		// the increment in one transaction so both the guard and the
		// arithmetic commit atomically or not at all. On a failed condition
		// nothing committed, so there is nothing to capture
		// (capturedWrite is deliberately not entered).
		if err := s.CaptureEnsure(r.Context(), scope); err != nil {
			writeErr(w, http.StatusServiceUnavailable, "not_owner", err.Error())
			return
		}
		txid, err = c.Tx(r.Context(), func(tx *sql.Tx) error {
			var exists bool
			if qerr := tx.QueryRowContext(r.Context(),
				`SELECT EXISTS(SELECT 1 FROM _cf_kv WHERE key=? AND (expires_ms=0 OR expires_ms>?))`,
				key, time.Now().UnixMilli()).Scan(&exists); qerr != nil {
				return qerr
			}
			if (cond == cellstore.CondAbsent && exists) || (cond == cellstore.CondPresent && !exists) {
				return cellstore.ErrConditionFailed
			}
			return c.IncrTxIn(r.Context(), tx, key, by, expiresMs, meta, &next)
		})
		if errors.Is(err, cellstore.ErrConditionFailed) {
			if s.Capture != nil && s.Capture.NativeCuts {
				if proofErr := s.CaptureWait(r.Context(), scope); proofErr != nil {
					s.captureErr(w, proofErr, "incr_failed")
					return
				}
			}
			writeJSON(w, http.StatusOK, map[string]any{"applied": false})
			return
		}
		if err == nil {
			if s.Capture != nil && s.Capture.NativeCuts {
				var position cell.LTXPosition
				position, err = s.captureWaitPosition(r.Context(), scope)
				txid = position.TXID
			} else {
				err = s.captureWaitTxID(r.Context(), scope, txid)
			}
		}
	} else {
		txid, err = s.capturedWriteTxID(r.Context(), scope, func() (uint64, error) {
			var werr error
			next, txid, werr = c.IncrTx(r.Context(), key, by, expiresMs, meta)
			return txid, werr
		})
	}
	if err != nil {
		if errors.Is(err, cellcapture.ErrNotOwner) {
			writeErr(w, http.StatusServiceUnavailable, "not_owner", "this node does not own the cell")
			return
		}
		if strings.Contains(err.Error(), "not an integer") {
			writeErr(w, http.StatusBadRequest, "not_integer", err.Error())
			return
		}
		writeErr(w, http.StatusInternalServerError, "incr_failed", err.Error())
		return
	}
	if expiresMs > 0 {
		s.syncKVExpiry(r.Context(), scope)
	}
	writeJSON(w, http.StatusOK, map[string]any{"value": next, "value_i64": strconv.FormatInt(next, 10), "applied": true, "txid": txid})
}

func (s *Server) handleKVDelete(w http.ResponseWriter, r *http.Request) {
	ns, key := s.scopeNS(r), r.URL.Query().Get("key")
	if ns == "" || key == "" {
		writeErr(w, http.StatusBadRequest, "invalid_arg", "ns and key are required")
		return
	}
	if kvKeyTooLarge(key) {
		writeErr(w, http.StatusBadRequest, "key_too_large", errKVKeyTooLarge.Error())
		return
	}
	if s.Store == nil {
		writeErr(w, http.StatusServiceUnavailable, "no_store", "cellstore not configured")
		return
	}
	scope, err := s.kvScope(r)
	if err != nil {
		kvScopeErr(w, err)
		return
	}
	if s.forwardOrClaim(w, r, scope, nil) {
		return
	}
	if s.ensureOrForward(w, r, scope, nil) {
		return
	}
	c, err := s.Store.Cell(r.Context(), scope)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "open_failed", err.Error())
		return
	}
	if err := s.capturedWrite(r.Context(), scope, func() error { return c.Delete(r.Context(), key) }); err != nil {
		if errors.Is(err, cellcapture.ErrNotOwner) {
			writeErr(w, http.StatusServiceUnavailable, "not_owner", "this node does not own the cell")
			return
		}
		writeErr(w, http.StatusInternalServerError, "delete_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleKVList(w http.ResponseWriter, r *http.Request) {
	if sc, err := s.kvScope(r); err == nil && s.forwardRead(w, r, sc, nil) {
		return
	}
	ns := s.scopeNS(r)
	if ns == "" {
		writeErr(w, http.StatusBadRequest, "invalid_arg", "ns is required")
		return
	}
	if s.Store == nil {
		writeErr(w, http.StatusServiceUnavailable, "no_store", "cellstore not configured")
		return
	}
	q := r.URL.Query()
	limit := 0
	if v := q.Get("limit"); v != "" {
		limit, _ = strconv.Atoi(v)
	}
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	scope, err := s.kvScope(r)
	if err != nil {
		kvScopeErr(w, err)
		return
	}
	c, err := s.Store.Cell(r.Context(), scope)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "open_failed", err.Error())
		return
	}
	if q.Get("with_metadata") == "1" {
		entries, err := c.ListMeta(r.Context(), q.Get("prefix"), q.Get("cursor"), limit)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, "list_failed", err.Error())
			return
		}
		items := make([]map[string]any, 0, len(entries))
		last := ""
		for _, e := range entries {
			item := map[string]any{"name": e.Key}
			if len(e.Meta) > 0 {
				item["metadata"] = base64.StdEncoding.EncodeToString(e.Meta)
			}
			if e.ExpiresMs > 0 {
				item["expiration"] = e.ExpiresMs / 1000
			}
			items = append(items, item)
			last = e.Key
		}
		cursor := ""
		if len(entries) == limit {
			cursor = last
		}
		writeJSON(w, http.StatusOK, map[string]any{"keys": items, "cursor": cursor, "list_complete": cursor == ""})
		return
	}
	keys, err := c.List(r.Context(), q.Get("prefix"), q.Get("cursor"), limit)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "list_failed", err.Error())
		return
	}
	cursor := ""
	if len(keys) == limit {
		cursor = keys[len(keys)-1]
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"keys": keys, "cursor": cursor, "list_complete": cursor == "",
	})
}

func (s *Server) handleKVGet(w http.ResponseWriter, r *http.Request) {
	if sc, err := s.kvScope(r); err == nil && s.forwardRead(w, r, sc, nil) {
		return
	}
	ns, key := s.scopeNS(r), r.URL.Query().Get("key")
	if ns == "" || key == "" {
		writeErr(w, http.StatusBadRequest, "invalid_arg", "ns and key are required")
		return
	}
	if kvKeyTooLarge(key) {
		writeErr(w, http.StatusBadRequest, "key_too_large", errKVKeyTooLarge.Error())
		return
	}
	if s.Store == nil {
		writeErr(w, http.StatusServiceUnavailable, "no_store", "cellstore not configured")
		return
	}
	scope, err := s.kvScope(r)
	if err != nil {
		kvScopeErr(w, err)
		return
	}
	c, err := s.Store.Cell(r.Context(), scope)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "open_failed", err.Error())
		return
	}
	v, meta, gerr := c.Get(r.Context(), key)
	if errors.Is(gerr, cellstore.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "not_found", "key not found")
		return
	}
	if gerr != nil {
		writeErr(w, http.StatusInternalServerError, "get_failed", gerr.Error())
		return
	}
	if len(meta) > 0 {
		w.Header().Set("x-cellhive-kv-metadata", base64.StdEncoding.EncodeToString(meta))
	}
	w.Header().Set("content-type", "application/octet-stream")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(v)
}

const (
	maxKVGetBatchKeys = 256
	maxKVGetBatchBody = 256 << 10
)

func (s *Server) handleKVGetBatch(w http.ResponseWriter, r *http.Request) {
	scope, err := s.kvScope(r)
	if err != nil {
		kvScopeErr(w, err)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxKVGetBatchBody+1))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "read_failed", err.Error())
		return
	}
	if len(body) > maxKVGetBatchBody {
		writeErr(w, http.StatusRequestEntityTooLarge, "batch_too_large", "batch body exceeds 256 KiB")
		return
	}
	if s.forwardRead(w, r, scope, body) {
		return
	}
	var req struct {
		Keys []string `json:"keys"`
	}
	if err := json.Unmarshal(body, &req); err != nil || len(req.Keys) == 0 || len(req.Keys) > maxKVGetBatchKeys {
		writeErr(w, http.StatusBadRequest, "invalid_arg", "keys must contain 1..256 entries")
		return
	}
	for _, key := range req.Keys {
		if key == "" {
			writeErr(w, http.StatusBadRequest, "invalid_arg", "key is required")
			return
		}
		if kvKeyTooLarge(key) {
			writeErr(w, http.StatusBadRequest, "key_too_large", errKVKeyTooLarge.Error())
			return
		}
	}
	if s.Store == nil {
		writeErr(w, http.StatusServiceUnavailable, "no_store", "cellstore not configured")
		return
	}
	c, err := s.Store.Cell(r.Context(), scope)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "open_failed", err.Error())
		return
	}
	got, err := c.GetMany(r.Context(), req.Keys)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "get_failed", err.Error())
		return
	}
	results := make([]map[string]any, len(got))
	for i, result := range got {
		item := map[string]any{"found": result.Found}
		if result.Found {
			item["value"] = base64.StdEncoding.EncodeToString(result.Value)
			if len(result.Meta) > 0 {
				item["metadata"] = base64.StdEncoding.EncodeToString(result.Meta)
			}
		}
		results[i] = item
	}
	writeJSON(w, http.StatusOK, map[string]any{"results": results})
}

type commitReq struct {
	Scope     string   `json:"scope"`
	Epoch     uint64   `json:"epoch"`
	Segment   string   `json:"segment"` // base64
	Followers []string `json:"followers"`
}

// handleCommit applies the fleet/bucket durability posture for a committed
// segment: replicate to followers (quorum 1) and ack, uploading to the bucket
// asynchronously; otherwise fall back to a synchronous bucket upload.
func (s *Server) handleCommit(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxCommitJSONBytes+1))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "read_failed", err.Error())
		return
	}
	if len(raw) > maxCommitJSONBytes {
		writeErr(w, http.StatusRequestEntityTooLarge, "body_too_large", "request exceeds cap")
		return
	}
	r.Body = io.NopCloser(bytes.NewReader(raw))
	var req commitReq
	if err := json.Unmarshal(raw, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "bad_json", err.Error())
		return
	}
	sc, err := cell.ParseScope(req.Scope)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_scope", err.Error())
		return
	}
	if s.forwardIfNonOwner(w, r, sc, raw) {
		return
	}
	if err := s.requireOwnerEpoch(r.Context(), sc, req.Epoch); err != nil {
		mapOwnerErr(w, err)
		return
	}
	seg, err := base64.StdEncoding.DecodeString(req.Segment)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "bad_segment", err.Error())
		return
	}
	if len(seg) > maxSegmentBytes {
		writeErr(w, http.StatusRequestEntityTooLarge, "segment_too_large", "segment exceeds cap")
		return
	}
	s.commitSegment(w, r, sc, req.Epoch, seg, req.Followers, false)
}

// handleCommitBinary accepts a raw LTX body, avoiding JSON/base64 overhead on
// the SQL capture hot path. Its proof semantics are identical to handleCommit.
func (s *Server) handleCommitBinary(w http.ResponseWriter, r *http.Request) {
	if doID, present, derr := doIdentityFromRequest(r); present {
		if derr != nil {
			writeErr(w, http.StatusBadRequest, "bad_do_owner", derr.Error())
			return
		}
		if derr = s.validateDOCommit(r.Context(), doID); derr != nil {
			writeErr(w, http.StatusConflict, "do_owner_moved", derr.Error())
			return
		}
		r = r.WithContext(context.WithValue(r.Context(), doCommitIdentityKey{}, doID))
	}
	if raw := r.Header.Get("x-cellhive-capture-owner-epoch"); raw != "" {
		epoch, err := strconv.ParseUint(raw, 10, 64)
		_, hasDO := r.Context().Value(doCommitIdentityKey{}).(doCommitIdentity)
		if err != nil || epoch == 0 || !hasDO || r.URL.Query().Get("pipelined") == "1" {
			writeErr(w, 400, "bad_capture_owner", "capture owner epoch requires a valid DO owner")
			return
		}
		r = r.WithContext(context.WithValue(r.Context(), captureOwnerEpochKey{}, epoch))
	}
	sc, err := cell.ParseScope(r.URL.Query().Get("scope"))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_scope", err.Error())
		return
	}
	epoch, err := strconv.ParseUint(r.URL.Query().Get("epoch"), 10, 64)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_epoch", err.Error())
		return
	}
	if r.URL.Query().Get("snapshot") == "1" || r.URL.Query().Get("native_file") == "1" {
		s.handleSnapshotStream(w, r, sc, epoch)
		return
	}
	if s.forwardIfNonOwner(w, r, sc, nil) {
		return
	}
	if err := s.requireCommitOwner(r.Context(), sc, epoch); err != nil {
		mapOwnerErr(w, err)
		return
	}
	seg, err := io.ReadAll(io.LimitReader(r.Body, maxSegmentBytes+1))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "read_failed", err.Error())
		return
	}
	if len(seg) > maxSegmentBytes {
		writeErr(w, http.StatusRequestEntityTooLarge, "segment_too_large", "segment exceeds cap")
		return
	}
	if _, err := ltx.ValidateNative(seg); err != nil {
		writeErr(w, http.StatusBadRequest, "bad_segment", err.Error())
		return
	}
	followers := splitHeader(r.Header.Get("x-cellhive-followers"))
	if r.URL.Query().Get("pipelined") == "1" && r.Header.Get("x-cellhive-bucket-proof") != "1" && s.PeerShipper != nil && s.Cfg.Durability != "bucket" {
		if len(followers) == 0 {
			followers = s.liveFollowers(r.Context(), 2)
		}
		base, _ := strconv.ParseUint(r.URL.Query().Get("base"), 10, 64)
		s.commitPipelined(w, r, sc, epoch, seg, followers, base)
		return
	}
	s.commitSegment(w, r, sc, epoch, seg, followers, true)
}

// commitPipelined writes the segment's frame under a per-scope ordered handoff
// (so the follower receives frames in txid order) and waits for its own ack.
// Concurrent pipelined commits therefore overlap their network wait above the
// frame-write, while the barrier stays contiguous.
//
// base is the first txid the client will send for this scope; the scope's
// ordering baseline is initialized from it so a chunk that arrives before a
// lower one is buffered rather than treated as the head.
func (s *Server) commitPipelined(w http.ResponseWriter, r *http.Request, sc cell.Scope, epoch uint64, seg []byte, followers []string, base uint64) {
	header, err := ltx.ValidateNative(seg)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "bad_segment", err.Error())
		return
	}
	if base == 0 {
		base = header.MinTXID
	}
	ctx := r.Context()
	key := sc.String() + "@" + strconv.FormatUint(epoch, 10)
	var fallback commitResult
	digest := sha256.Sum256(seg)
	future, err := s.ordered.Do(ctx, key, base, header.MinTXID, header.MaxTXID, digest, func() (<-chan peer.CommitAck, error) {
		// Choosing the proof is part of the ordered handoff. Otherwise a later
		// fleet frame could race an earlier frame still publishing its spool ID.
		fleet := len(followers) > 0 && s.openFleetSession(ctx, epoch, followers)
		requireBucket := false
		if doID, ok := ctx.Value(doCommitIdentityKey{}).(doCommitIdentity); fleet && ok {
			requireBucket = s.ensureDOCommitPointer(ctx, sc, doID) != nil
		}
		if requireBucket && s.Cfg.Durability == "fleet" {
			return nil, errFollowerRequired
		}
		if !fleet || requireBucket {
			var err error
			fallback, err = s.commitSegmentCore(ctx, sc, epoch, seg, followers, true, requireBucket)
			return nil, err
		}
		if err := s.flushFleetPredecessors(ctx, sc); err != nil {
			return nil, err
		}
		return s.PeerShipper.ShipNowAsync(ctx, followers, sc, epoch, seg)
	})
	if err != nil {
		s.Log.Warn("pipelined commit dispatch failed", "err", err, "start", header.MinTXID)
		writeErr(w, http.StatusServiceUnavailable, "commit_failed", err.Error())
		return
	}
	confirm := func() bool {
		if err := s.ordered.confirm(ctx, key, header.MinTXID, digest); err != nil {
			writeErr(w, http.StatusServiceUnavailable, "commit_failed", err.Error())
			return false
		}
		return true
	}
	if fallback.Mode != "" {
		if !confirm() {
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"mode": fallback.Mode, "key": fallback.Key, "etag": fallback.Etag, "acked_by": fallback.AckedBy})
		return
	}
	select {
	case ack, ok := <-future:
		if !ok || (ack.Err == nil && ack.AckedBy == "") {
			writeErr(w, http.StatusServiceUnavailable, "follower_required", errFollowerRequired.Error())
			return
		}
		if ack.Err != nil {
			s.Log.Warn("pipelined commit ack failed", "err", ack.Err, "start", header.MinTXID)
			writeErr(w, http.StatusServiceUnavailable, "commit_failed", ack.Err.Error())
			return
		}
		if !confirm() {
			return
		}
		if s.Uploader != nil {
			s.Uploader.Enqueue(context.Background(), sc, epoch, seg)
		}
		s.commits.Add(1)
		writeJSON(w, http.StatusOK, map[string]any{"mode": "fleet", "acked_by": ack.AckedBy})
	case <-ctx.Done():
		writeErr(w, http.StatusServiceUnavailable, "commit_failed", ctx.Err().Error())
		return
	}
}

func splitHeader(value string) []string {
	var out []string
	for _, item := range strings.Split(value, ",") {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	return out
}

// captureCommitter adapts commitSegmentCore to cellcapture.Committer. It
// accepts a follower fsync, a completed bucket upload, and a local spool fsync
// whose object upload is still batched. It rejects bucket-async, which can
// ack before anything durable exists.
type captureCommitter struct{ s *Server }

func (c captureCommitter) Commit(ctx context.Context, scope cell.Scope, epoch uint64, segment []byte) error {
	res, err := c.s.commitSegmentCore(ctx, scope, epoch, segment, nil, false, false)
	if err != nil {
		return err
	}
	switch res.Mode {
	case "fleet", "bucket", "bucket-batch", "bucket-spool":
		return nil
	default:
		return fmt.Errorf("cellcapture: commit was not durable (mode %q)", res.Mode)
	}
}

// CommitBatch proves a group of snapshot parts durable. With fleet followers the
// parts are replicated in parallel (bounded), which is the cold-snapshot win;
// without followers they are grouped into a few bucket objects so a 12-part
// snapshot is a few PUTs instead of twelve serial ones (ADR-272).
func (c captureCommitter) CommitBatch(ctx context.Context, scope cell.Scope, epoch uint64, segments [][]byte) error {
	return c.s.commitSegmentBatchCore(ctx, scope, epoch, segments)
}

// CommitSnapshotFile publishes the complete streamed snapshot as one LTX
// object. The spool is local and fully fsynced before this method is called, so
// the bucket never exposes an incomplete snapshot object.
func (c captureCommitter) CommitSnapshotFile(ctx context.Context, scope cell.Scope, epoch, txid uint64, path string, size int64) error {
	if size <= 0 {
		return fmt.Errorf("cellcapture: empty snapshot spool")
	}
	if c.s.Replica == nil {
		return fmt.Errorf("cellcapture: replica is unavailable")
	}
	if _, _, err := c.s.Replica.AppendSnapshotFile(ctx, scope, epoch, path, size); err != nil {
		return err
	}
	return nil
}

// maxSnapshotParallel bounds concurrent follower replications for one batch.
const maxSnapshotParallel = 4

// maxSnapshotUploadBytes bounds one grouped bucket object. It stays under the
// 64MiB maxSegmentBytes cap so the object can also be replicated/read as a
// segment batch.
const maxSnapshotUploadBytes = 32 << 20

func (s *Server) commitSegmentBatchCore(ctx context.Context, sc cell.Scope, epoch uint64, segments [][]byte) error {
	if len(segments) == 0 {
		return nil
	}
	if s.Owner != nil {
		if err := s.requireOwnerEpoch(ctx, sc, epoch); err != nil {
			return err
		}
	}
	followers := s.liveFollowers(ctx, 2)
	if s.Cfg.Durability != "bucket" && s.PeerMgr != nil && len(followers) > 0 {
		if !s.openFleetSession(ctx, epoch, followers) {
			s.Log.Warn("fleet recovery ensemble unavailable for snapshot batch", "epoch", epoch)
		} else {
			sem := make(chan struct{}, maxSnapshotParallel)
			errCh := make(chan error, len(segments))
			var wg sync.WaitGroup
			for _, seg := range segments {
				wg.Add(1)
				go func(seg []byte) {
					defer wg.Done()
					sem <- struct{}{}
					defer func() { <-sem }()
					res, err := s.commitSegmentCore(ctx, sc, epoch, seg, followers, false, false)
					if err != nil {
						errCh <- err
						return
					}
					switch res.Mode {
					case "fleet", "bucket", "bucket-batch", "bucket-spool":
					default:
						errCh <- fmt.Errorf("cellcapture: batch commit was not durable (mode %q)", res.Mode)
					}
				}(seg)
			}
			wg.Wait()
			close(errCh)
			for err := range errCh {
				if err != nil {
					return err
				}
			}
			return nil
		}
	}
	if s.Cfg.Durability == "fleet" {
		return errFollowerRequired
	}
	// Bucket posture: group parts into bounded objects and wait for each.
	var group [][]byte
	groupBytes := 0
	flush := func() error {
		if len(group) == 0 {
			return nil
		}
		segs := group
		group, groupBytes = nil, 0
		if s.Uploader != nil {
			if err := s.Uploader.EnqueueBatchWait(ctx, sc, epoch, segs); err != nil {
				return err
			}
		} else {
			if _, _, err := s.Replica.AppendBatch(ctx, sc, epoch, segs); err != nil {
				return err
			}
		}
		s.commits.Add(uint64(len(segs)))
		return nil
	}
	for _, seg := range segments {
		if groupBytes > 0 && groupBytes+len(seg) > maxSnapshotUploadBytes {
			if err := flush(); err != nil {
				return err
			}
		}
		group = append(group, seg)
		groupBytes += len(seg)
	}
	return flush()
}

// CaptureCommitter returns the committer the cellcapture manager uses.
func (s *Server) CaptureCommitter() cellcapture.Committer { return captureCommitter{s} }

// CaptureWrite runs a cell write through capture and waits for a durable proof
// (RPO=0). It is the exported form of capturedWrite for other components (e.g.
// the queue consumer runner, ADR-119).
func (s *Server) CaptureWrite(ctx context.Context, sc cell.Scope, fn func() error) error {
	return s.capturedWrite(ctx, sc, fn)
}

// capturedWrite ensures capture for the scope, runs the write, then waits for a
// durable proof covering it (RPO=0). With no capture configured it is a plain
// local write (dev/no-replication mode).
func (s *Server) capturedWrite(ctx context.Context, scope cell.Scope, write func() error) error {
	_, err := s.capturedWriteProof(ctx, scope, write)
	return err
}

func (s *Server) capturedWriteProof(ctx context.Context, scope cell.Scope, write func() error) (cell.LTXPosition, error) {
	// A failed durability wait may still leave a committed outbox revision.
	// The relay proves it durable before publication; notifications grant nothing.
	if s.scheduleOutboxActive.Load() {
		defer s.NudgeScheduleOutbox(scope)
	}
	return s.capturedWriteProofWithoutScheduleNotification(ctx, scope, write)
}

// capturedWriteWithoutScheduleNotification preserves the durability gate for
// relay ACKs, which do not create new scheduling work. Business writes must use
// capturedWrite so a committed revision is notified even if its proof fails.
func (s *Server) capturedWriteWithoutScheduleNotification(ctx context.Context, scope cell.Scope, write func() error) error {
	_, err := s.capturedWriteProofWithoutScheduleNotification(ctx, scope, write)
	return err
}

func (s *Server) capturedWriteProofWithoutScheduleNotification(ctx context.Context, scope cell.Scope, write func() error) (cell.LTXPosition, error) {
	if !s.ackAllowed(time.Now()) {
		return cell.LTXPosition{}, owner.ErrNotOwner
	}
	if s.Capture == nil {
		return cell.LTXPosition{}, write()
	}
	if err := s.ensureControlSchema(ctx, scope); err != nil {
		return cell.LTXPosition{}, err
	}
	if _, err := s.Capture.Ensure(ctx, scope); err != nil {
		return cell.LTXPosition{}, err
	}
	if err := write(); err != nil {
		return cell.LTXPosition{}, err
	}
	c, err := s.Store.Cell(ctx, scope)
	if err != nil {
		return cell.LTXPosition{}, err
	}
	ticket, err := c.CaptureTicket(ctx)
	if err != nil {
		return cell.LTXPosition{}, err
	}
	ctx, span := telemetry.Tracer().Start(ctx, "cell.durability_proof",
		trace.WithSpanKind(trace.SpanKindInternal),
		trace.WithAttributes(telemetry.ScopeAttrs(scope.Namespace, scope.Class, scope.ID, scope.String())...))
	proofStart := time.Now()
	position, werr := s.Capture.WaitTicket(ctx, scope, ticket)
	span.SetAttributes(attribute.String("cell.txid", strconv.FormatUint(position.TXID, 10)))
	s.recordProof(scope.Namespace, time.Since(proofStart))
	if werr == nil && !s.ackAllowed(time.Now()) {
		// The proof arrived, but this node lost its lease while waiting. A peer
		// may already be taking the cell over, so the ack must not be released.
		werr = owner.ErrNotOwner
	}
	telemetry.End(span, werr)
	if werr != nil {
		return cell.LTXPosition{}, werr
	}
	return position, nil
}

// capturedWriteTxID is the exact-ticket form of capturedWrite. The write
// returns the transaction it committed, so the output gate cannot accidentally
// wait for a later concurrent transaction in the same cell.
func (s *Server) capturedWriteTxID(ctx context.Context, scope cell.Scope, write func() (uint64, error)) (uint64, error) {
	if s.Capture != nil && s.Capture.NativeCuts {
		conditionFailed := false
		position, err := s.capturedWriteProof(ctx, scope, func() error {
			_, err := write()
			if errors.Is(err, cellstore.ErrConditionFailed) {
				conditionFailed = true
				return nil
			}
			return err
		})
		if err == nil && conditionFailed {
			return position.TXID, cellstore.ErrConditionFailed
		}
		return position.TXID, err
	}
	if !s.ackAllowed(time.Now()) {
		return 0, owner.ErrNotOwner
	}
	if s.Capture == nil {
		return write()
	}
	if err := s.ensureControlSchema(ctx, scope); err != nil {
		return 0, err
	}
	ensureCtx, ensureSpan := telemetry.Tracer().Start(ctx, "cell.capture_ensure")
	_, ensureErr := s.Capture.Ensure(ensureCtx, scope)
	telemetry.End(ensureSpan, ensureErr)
	if err := ensureErr; err != nil {
		return 0, err
	}
	_, writeSpan := telemetry.Tracer().Start(ctx, "cell.sqlite_write")
	txid, err := write()
	writeSpan.SetAttributes(attribute.String("cell.txid", strconv.FormatUint(txid, 10)))
	telemetry.End(writeSpan, err)
	if err != nil {
		return txid, err
	}
	return txid, s.captureWaitTxID(ctx, scope, txid)
}

func (s *Server) captureWaitTxID(ctx context.Context, scope cell.Scope, txid uint64) error {
	if s.Capture != nil && s.Capture.NativeCuts {
		return s.CaptureWait(ctx, scope)
	}
	if !s.ackAllowed(time.Now()) {
		if s.Lease != nil {
			s.Log.Warn("capture ack fenced", "scope", scope.String(), "txid", txid, "lease_healthy", s.Lease.Healthy(time.Now()), "legacy_peer", s.Lease.LegacyPeerVisible(time.Now()))
		}
		return owner.ErrNotOwner
	}
	if s.Capture == nil {
		return nil
	}
	ctx, span := telemetry.Tracer().Start(ctx, "cell.durability_proof",
		trace.WithSpanKind(trace.SpanKindInternal),
		trace.WithAttributes(telemetry.ScopeAttrs(scope.Namespace, scope.Class, scope.ID, scope.String())...))
	span.SetAttributes(attribute.String("cell.txid", strconv.FormatUint(txid, 10)))
	proofStart := time.Now()
	werr := s.Capture.Wait(ctx, scope, txid)
	s.recordProof(scope.Namespace, time.Since(proofStart))
	if werr == nil && !s.ackAllowed(time.Now()) {
		// The proof arrived, but this node lost its lease while waiting. A peer
		// may already be taking the cell over, so the ack must not be released.
		werr = owner.ErrNotOwner
	}
	telemetry.End(span, werr)
	return werr
}

// CaptureEnsure starts the capture pipeline for a scope without performing a
// write. For handlers that conditionally write (a CAS miss commits nothing,
// so there is no txid to wait for) but must still arm capture before their
// own transaction.
// ensureOrForward preflights capture ownership before a KV write. If the
// cached owner said this node but capture no longer agrees, the write has not
// run yet, so it is safe to invalidate the owner hint and forward to the real
// owner. After a write starts, an ErrNotOwner must stay a fail-closed 503.
func (s *Server) ensureOrForward(w http.ResponseWriter, r *http.Request, sc cell.Scope, preRead []byte) bool {
	if err := s.CaptureEnsure(r.Context(), sc); err != nil {
		if errors.Is(err, cellcapture.ErrNotOwner) {
			s.Log.Warn("capture ensure not owner; forwarding", "scope", sc.String())
			if s.Owner != nil {
				s.Owner.Invalidate(sc)
			}
			// A forwarded request has not executed its write yet. Tell the
			// entry node to refresh ownership and retry once (ADR-120); a
			// 503 would be treated as an ambiguous result and never retried.
			if r.Header.Get(ownerclient.ForwardedHeader) != "" {
				writeErr(w, http.StatusConflict, "not_owner", "this node does not own the cell")
				return true
			}
			if s.forwardIfNonOwner(w, r, sc, preRead) {
				return true
			}
			writeErr(w, http.StatusServiceUnavailable, "not_owner", "this node does not own the cell")
			return true
		}
		s.captureErr(w, err, "ensure_failed")
		return true
	}
	return false
}

func (s *Server) CaptureEnsure(ctx context.Context, scope cell.Scope) error {
	ctx, span := telemetry.Tracer().Start(ctx, "cell.capture_preflight")
	defer span.End()
	if s.Capture == nil {
		return nil
	}
	if err := s.ensureControlSchema(ctx, scope); err != nil {
		return err
	}
	_, err := s.Capture.Ensure(ctx, scope)
	return err
}

// ensureControlSchema installs the control schema before capture snapshots a
// cold control cell. The DDL commits are unnumbered (no txid bump), so they must
// not run after capture has labelled its WAL transactions.
func (s *Server) ensureControlSchema(ctx context.Context, scope cell.Scope) error {
	if s.Control == nil || scope != control.Scope() {
		return nil
	}
	return s.Control.EnsureSchema(ctx)
}

// CaptureWait blocks until the scope's current cell txid has a durable proof.
// It is the second half of capturedWrite for callers that ran their own
// conditional transaction.
func (s *Server) CaptureWait(ctx context.Context, scope cell.Scope) error {
	_, err := s.captureWaitPosition(ctx, scope)
	return err
}

func (s *Server) captureWaitPosition(ctx context.Context, scope cell.Scope) (cell.LTXPosition, error) {
	if s.Capture == nil {
		return cell.LTXPosition{}, nil
	}
	c, err := s.Store.Cell(ctx, scope)
	if err != nil {
		return cell.LTXPosition{}, err
	}
	ticket, err := c.CaptureTicket(ctx)
	if err != nil {
		return cell.LTXPosition{}, err
	}
	position, err := s.Capture.WaitTicket(ctx, scope, ticket)
	if err != nil {
		return cell.LTXPosition{}, err
	}
	if !s.ackAllowed(time.Now()) {
		return cell.LTXPosition{}, owner.ErrNotOwner
	}
	return position, nil
}

// captureErr writes the standard error for a capture-gated store call.
func (s *Server) captureErr(w http.ResponseWriter, err error, code string) {
	if errors.Is(err, cellcapture.ErrNotOwner) {
		s.Log.Warn("capture write not owner", "code", code)
		writeErr(w, http.StatusServiceUnavailable, "not_owner", "this node does not own the cell")
		return
	}
	// A hydrate/commit timeout is not a malformed request. Returning 400 here
	// made user-runtime log "invocation persistence failed: 400" for what is a
	// transient storage problem.
	if errors.Is(err, context.DeadlineExceeded) {
		writeErr(w, http.StatusGatewayTimeout, "storage_timeout", err.Error())
		return
	}
	if errors.Is(err, context.Canceled) {
		writeErr(w, http.StatusServiceUnavailable, "storage_canceled", err.Error())
		return
	}
	writeErr(w, http.StatusServiceUnavailable, code, err.Error())
}

var errFollowerRequired = errors.New("fleet commit requires a durable acknowledgement from another node")

// commitResult reports how a segment was proven durable.
type commitResult struct {
	Mode    string
	AckedBy string
	Key     string
	Etag    string
}

// commitSegmentCore replicates one segment with the configured durability
// posture and returns its proof. Fleet (peer fsync) is preferred; the bucket
// upload is asynchronous/batched. With no eligible peer, fleet fails. In auto
// mode the segment is fsynced to the local spool and acknowledged.
// The object joins the same flush as a
// follower-acked upload. A spool that cannot persist the segment still waits
// for its own upload. Shared by the HTTP commit handlers and the cellstore
// capture committer.
func (s *Server) commitSegmentCore(ctx context.Context, sc cell.Scope, epoch uint64, seg []byte, followers []string, prebatched, requireBucket bool) (result commitResult, commitErr error) {
	started := time.Now()
	stage := started
	var ownerTime, selectTime, sessionTime, replicateTime, bucketTime, enqueueTime time.Duration
	var leaseSnapshot []lease.NodeLease
	reason := "configured_bucket"
	if requireBucket {
		reason = "required_bucket"
	}
	defer func() {
		elapsed := time.Since(started)
		if elapsed < 50*time.Millisecond || s.Log == nil {
			return
		}
		attrs := []any{"scope", sc.String(), "epoch", epoch, "mode", result.Mode, "reason", reason, "total_ms", float64(elapsed) / float64(time.Millisecond), "owner_ms", float64(ownerTime) / float64(time.Millisecond), "select_ms", float64(selectTime) / float64(time.Millisecond), "session_ms", float64(sessionTime) / float64(time.Millisecond), "replicate_ms", float64(replicateTime) / float64(time.Millisecond), "enqueue_ms", float64(enqueueTime) / float64(time.Millisecond), "bucket_ms", float64(bucketTime) / float64(time.Millisecond), "followers", len(followers), "lease_snapshot", leaseSnapshot, "err", commitErr}
		if h, err := ltx.ParseNativeHeader(seg); err == nil {
			attrs = append(attrs, "start_txid", h.MinTXID, "end_txid", h.MaxTXID)
		}
		s.Log.Info("slow cell commit", attrs...)
	}()
	if !s.ackAllowed(time.Now()) {
		return commitResult{}, owner.ErrNotOwner
	}
	// Epoch fence at the commit boundary: an in-flight write whose ownership
	// moved while it was being captured must not be committed under the old
	// epoch prefix (the new owner's restore would not contain it). The HTTP
	// paths check this too; doing it here covers every caller, including the
	// capture loop's own commits.
	if s.Owner != nil {
		if err := s.requireCommitOwner(ctx, sc, epoch); err != nil {
			return commitResult{}, err
		}
	}
	ownerTime = time.Since(stage)
	stage = time.Now()
	// Durability posture: "bucket" skips peers entirely; "auto" and "fleet" try
	// peers first.
	tryFleet := !requireBucket && s.Cfg.Durability != "bucket"
	if tryFleet {
		reason = "no_eligible_follower"
	}
	if tryFleet && len(followers) == 0 {
		// liveFollowers reads the in-memory lease snapshot; it must not block a
		// capture commit on a bucket List (lease.SampleCached refreshes in the
		// background).
		followers, leaseSnapshot = s.liveFollowersSnapshot(ctx, 2)
	}
	selectTime = time.Since(stage)
	if tryFleet && len(followers) > 0 && s.PeerMgr == nil {
		reason = "peer_manager_unavailable"
	}
	if tryFleet && len(followers) > 0 && s.PeerMgr != nil {
		reason = "session_unavailable"
		stage = time.Now()
		sessionOK := s.openFleetSession(ctx, epoch, followers)
		sessionTime = time.Since(stage)
		if !sessionOK {
			s.Log.Warn("fleet recovery ensemble unavailable", "epoch", epoch)
		} else {
			if doID, ok := ctx.Value(doCommitIdentityKey{}).(doCommitIdentity); ok {
				if err := s.ensureDOCommitPointer(ctx, sc, doID); err != nil {
					s.Log.Warn("DO follower recovery coordinate unavailable", "scope", sc.String(), "err", err)
					reason = "do_coordinate_unavailable"
					requireBucket = true
				} else if err := s.validateDOCommit(ctx, doID); err != nil {
					return commitResult{}, err
				}
			}
			if !requireBucket {
				if err := s.flushFleetPredecessors(ctx, sc); err != nil {
					return commitResult{}, err
				}
				stage = time.Now()
				var ackedBy string
				var rerr error
				if prebatched && s.PeerShipper != nil {
					ackedBy, rerr = s.PeerShipper.ShipNow(ctx, followers, sc, epoch, seg)
				} else {
					ackedBy, rerr = s.replicate(ctx, followers, sc, epoch, seg)
				}
				replicateTime = time.Since(stage)
				reason = "replication_failed"
				if rerr == nil && ackedBy != "" {
					reason = "peer_ack"
					if s.Uploader != nil {
						enqueueStart := time.Now()
						s.Uploader.Enqueue(context.Background(), sc, epoch, seg)
						enqueueTime = time.Since(enqueueStart)
					} else {
						go func() {
							_, _, _ = s.Replica.Append(context.Background(), sc, epoch, seg)
						}()
					}
					s.commits.Add(1)
					s.recordCommit("fleet")
					return commitResult{Mode: "fleet", AckedBy: ackedBy}, nil
				}
				s.recordCommit("fleet-error")
			}
		}
	}

	if tryFleet && s.Cfg.Durability == "fleet" {
		return commitResult{}, fmt.Errorf("%w: %s", errFollowerRequired, reason)
	}
	// Explicit bucket proof must wait for the object PUT; local spool fsync
	// is not enough for x-cellhive-bucket-proof / RequireBucket callers.
	if s.Uploader != nil {
		bucketStart := time.Now()
		if !requireBucket {
			if err := s.Uploader.EnqueueSpool(ctx, sc, epoch, seg); err == nil {
				bucketTime = time.Since(bucketStart)
				s.commits.Add(1)
				s.recordCommit("bucket-spool")
				return commitResult{Mode: "bucket-spool"}, nil
			}
		}
		err := s.Uploader.EnqueueWait(ctx, sc, epoch, seg)
		bucketTime = time.Since(bucketStart)
		if err != nil {
			return commitResult{}, err
		}
		s.commits.Add(1)
		s.recordCommit("bucket-batch")
		return commitResult{Mode: "bucket-batch"}, nil
	}

	bucketStart := time.Now()
	key, etag, uerr := s.Replica.Append(ctx, sc, epoch, seg)
	bucketTime = time.Since(bucketStart)
	if uerr != nil {
		return commitResult{}, uerr
	}
	s.commits.Add(1)
	s.recordCommit("bucket")
	return commitResult{Mode: "bucket", Key: key, Etag: etag}, nil
}

// A follower can only recover a continuation when its predecessor and the
// control data needed to route to it survive the loss of the owner's disk.
func (s *Server) flushFleetPredecessors(ctx context.Context, sc cell.Scope) error {
	if sc != control.Scope() {
		if err := s.Uploader.FlushLocalOnly(ctx, control.Scope()); err != nil {
			return err
		}
	}
	return s.Uploader.FlushLocalOnly(ctx, sc)
}

// openFleetSession establishes the immutable recovery coordinates before any
// follower acknowledgement. A process session uses one follower ensemble;
// individual cells can have different epochs, which are stored per fragment.
// Changing followers without sealing and starting a new session would leave
// the node-log unable to name every follower with acknowledged data.
//
// Only the first opener performs peer prepare/node-log I/O. Other callers wait
// on a per-session opening channel instead of holding sessionMu across the
// network.
func (s *Server) openFleetSession(ctx context.Context, epoch uint64, followers []string) bool {
	if s.NodeLog == nil {
		return false
	}
	followers = append([]string(nil), followers...)
	sort.Strings(followers)
	for {
		s.sessionMu.Lock()
		if s.sessionOpen {
			ok := s.sessionMatchesLocked(ctx, followers)
			s.sessionMu.Unlock()
			return ok
		}
		if ch := s.sessionOpening; ch != nil {
			s.sessionMu.Unlock()
			select {
			case <-ch:
				continue
			case <-ctx.Done():
				return false
			}
		}
		ch := make(chan struct{})
		s.sessionOpening = ch
		s.sessionMu.Unlock()

		ok, refs := s.openFleetSessionSlow(ctx, epoch, followers)

		s.sessionMu.Lock()
		if ok {
			s.sessionOpen = true
			s.sessionFollowers = followers
			s.sessionRefs = refs
		}
		s.sessionOpening = nil
		close(ch)
		s.sessionMu.Unlock()
		return ok
	}
}

// sessionMatchesLocked validates an already-open session without network I/O.
func (s *Server) sessionMatchesLocked(ctx context.Context, followers []string) bool {
	if s.PeerTargets == nil || s.Lease == nil {
		return slicesEqual(s.sessionFollowers, followers)
	}
	refs := make(map[string]cell.PeerIdentity, len(followers))
	for _, addr := range followers {
		for _, l := range s.Lease.SampleCached(ctx, s.followerSampleTTL()) {
			if l.Node != s.Cfg.NodeID && l.PeerURL == addr && l.Live(time.Now()) && l.Instance != "" {
				refs[addr] = cell.PeerIdentity{Node: l.Node, Instance: l.Instance}
				break
			}
		}
		if _, ok := refs[addr]; !ok {
			return false
		}
	}
	if len(refs) != len(s.sessionRefs) {
		return false
	}
	for _, id := range refs {
		if !s.sessionRefs[id] {
			return false
		}
	}
	return s.PeerTargets.Bind(refs) == nil
}

// openFleetSessionSlow performs the one-time peer prepare and node-log open.
// It must not be called while holding sessionMu.
func (s *Server) openFleetSessionSlow(ctx context.Context, epoch uint64, followers []string) (bool, map[cell.PeerIdentity]bool) {
	if s.PeerTargets == nil || s.Lease == nil {
		if _, err := s.NodeLog.Open(ctx, s.Cfg.SessionID, epoch, followers); err != nil {
			s.Log.Warn("node-log open failed", "err", err)
			return false, nil
		}
		return true, nil
	}
	refs := make(map[string]cell.PeerIdentity, len(followers))
	for _, addr := range followers {
		for _, l := range s.Lease.SampleCached(ctx, s.followerSampleTTL()) {
			if l.Node != s.Cfg.NodeID && l.PeerURL == addr && l.Live(time.Now()) && l.Instance != "" {
				refs[addr] = cell.PeerIdentity{Node: l.Node, Instance: l.Instance}
				break
			}
		}
		if _, ok := refs[addr]; !ok {
			return false, nil
		}
	}
	if err := s.PeerTargets.Bind(refs); err != nil {
		return false, nil
	}
	tr := peer.NewHTTPTransport(s.Cfg.TokenPeer, nil)
	tr.Targets = s.PeerTargets
	for addr := range refs {
		if err := tr.Prepare(ctx, addr, s.Cfg.SessionID); err != nil {
			s.Log.Warn("prepare follower failed", "err", err)
			return false, nil
		}
	}
	if _, err := s.NodeLog.OpenIdentified(ctx, s.Cfg.SessionID, epoch, refs); err != nil {
		s.Log.Warn("node-log open failed", "err", err)
		return false, nil
	}
	set := make(map[cell.PeerIdentity]bool, len(refs))
	for _, id := range refs {
		set[id] = true
	}
	return true, set
}

func slicesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// commitSegment is the HTTP wrapper around commitSegmentCore.
func (s *Server) commitSegment(w http.ResponseWriter, r *http.Request, sc cell.Scope, epoch uint64, seg []byte, followers []string, prebatched bool) {
	res, err := s.commitSegmentCore(r.Context(), sc, epoch, seg, followers, prebatched, r.Header.Get("x-cellhive-bucket-proof") == "1")
	if errors.Is(err, errFollowerRequired) {
		writeErr(w, http.StatusServiceUnavailable, "follower_required", err.Error())
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "bucket_failed", err.Error())
		return
	}
	out := map[string]any{"mode": res.Mode}
	if res.AckedBy != "" {
		out["acked_by"] = res.AckedBy
	}
	if res.Key != "" {
		out["key"] = res.Key
	}
	if res.Etag != "" {
		out["etag"] = res.Etag
	}
	writeJSON(w, http.StatusOK, out)
}

// liveFollowers returns up to max peer URLs of live nodes other than this one.
// It uses the cached node sample so the hot path never Lists the object store.
func (s *Server) liveFollowers(ctx context.Context, max int) []string {
	out, _ := s.liveFollowersSnapshot(ctx, max)
	return out
}

// liveFollowersSnapshot retains the exact selection snapshot for slow-commit diagnostics.
func (s *Server) liveFollowersSnapshot(ctx context.Context, max int) ([]string, []lease.NodeLease) {
	if s.Lease == nil {
		return nil, nil
	}
	leases := s.Lease.SampleCached(ctx, s.followerSampleTTL())
	out := selectFollowers(leases, s.Cfg.NodeID, s.Cfg.PlacementAZ, time.Now(), max)
	s.followerCount.Store(int64(len(out)))
	return out, leases
}

// selectFollowers picks up to max live peers, preferring a different failure
// domain (AZ) first so one zone loss cannot take every replica (ADR-151). Self,
// expired leases and peers without a peer_url are skipped.
func selectFollowers(leases []lease.NodeLease, self, selfAZ string, now time.Time, max int) []string {
	if max <= 0 {
		max = 2
	}
	var otherAZ, sameAZ []string
	for _, l := range leases {
		if l.Node == self || !l.Live(now) || l.PeerURL == "" {
			continue
		}
		if selfAZ != "" && l.AZ != "" && l.AZ != selfAZ {
			otherAZ = append(otherAZ, l.PeerURL)
			continue
		}
		sameAZ = append(sameAZ, l.PeerURL)
	}
	out := append(otherAZ, sameAZ...)
	if len(out) > max {
		out = out[:max]
	}
	return out
}

// followerSampleTTL bounds how often the node list is refreshed. It must stay
// comfortably below the node lease TTL: a 5s cache with a 3s lease would mark
// every live peer expired for two seconds per refresh, silently degrading
// fleet writes to the bucket ("no eligible peer").
func (s *Server) followerSampleTTL() time.Duration {
	ttl := 5 * time.Second
	if s.Cfg.LeaseTTL > 0 && s.Cfg.LeaseTTL/2 < ttl {
		ttl = s.Cfg.LeaseTTL / 2
	}
	if ttl < 100*time.Millisecond {
		ttl = 100 * time.Millisecond
	}
	return ttl
}

// Run starts the HTTP server and serves until ctx is cancelled.
func (s *Server) Run(ctx context.Context) error {
	var shutdown func(context.Context) error
	var errCh chan error
	if s.StartupListener != nil {
		s.StartupListener.Promote(s.Handler())
		shutdown = s.StartupListener.Shutdown
		errCh = s.StartupListener.Errors
	} else {
		srv := &http.Server{Addr: s.Cfg.RESTAddr, Handler: s.Handler(), ReadHeaderTimeout: 10 * time.Second}
		shutdown = srv.Shutdown
		errCh = make(chan error, 2)
		go func() {
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- err
			}
		}()
	}

	// The control plane listens separately (ADR-012) with its own credential; the
	// data listener never exposes control writes.
	var admin *http.Server
	if s.Control != nil && s.Cfg.AdminAddr != "" && s.Cfg.RootKey != "" {
		admin = &http.Server{Addr: s.Cfg.AdminAddr, Handler: s.AdminHandler(), ReadHeaderTimeout: 10 * time.Second}
		go func() {
			s.Log.Info("cell-agent admin listening", "addr", s.Cfg.AdminAddr)
			if err := admin.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- err
			}
		}()
	} else {
		s.Log.Info("cell-agent admin disabled", "control", s.Control != nil, "addr", s.Cfg.AdminAddr, "root_key_set", s.Cfg.RootKey != "")
	}

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if admin != nil {
			_ = admin.Shutdown(shutdownCtx)
		}
		return shutdown(shutdownCtx)
	case err := <-errCh:
		return err
	}
}
