// Command do-runtime launches the CellHive do-runtime workerd process
// (docs/durable-objects.md): a native Durable Object host actor with local-disk
// SQLite storage (ADR-077).
package doruntimeapp

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"cellhive/internal/config"
	"cellhive/internal/doruntime"
	"cellhive/internal/opensandbox"
	"cellhive/internal/runtimelog"
)

func Main() {
	renderOnly := flag.Bool("render-only", false, "render the workerd config, print its path and exit")
	gate := flag.Bool("gate", true, "enable the durable output gate (disable only for local tests)")
	opts := supervisorOptions{}
	flag.StringVar(&opts.Listen, "listen", getenv("CELLHIVE_DO_GATE_LISTEN", ":18901"), "local durability gate listen address")
	flag.StringVar(&opts.ScopePrefix, "scope-prefix", "workerd/__do__", "capture scope namespace/class")
	flag.Uint64Var(&opts.Epoch, "epoch", 1, "standalone capture epoch; owned shards use owner epoch")
	flag.StringVar(&opts.Followers, "follower", "", "comma-separated follower URLs")
	flag.BoolVar(&opts.Restore, "restore", false, "restore captured files and exit")
	flag.BoolVar(&opts.RestoreIfPresent, "restore-if-present", false, "restore captured files if present and exit")
	flag.StringVar(&opts.RestoreObject, "restore-object", "", "restore only storage_id/class/name")
	flag.Parse()
	if !*gate && (opts.Restore || opts.RestoreIfPresent || opts.RestoreObject != "") {
		fmt.Fprintln(os.Stderr, "restore options require -gate=true")
		os.Exit(2)
	}

	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	for _, w := range config.LegacyEnvWarnings() {
		log.Warn(w)
	}

	cellURL := getenv("CELLHIVE_CELL_URL", "http://127.0.0.1:7001")
	// Role credentials are HKDF-derived from CELLHIVE_ROOT_KEY (ADR-137).
	creds := config.DeriveCredentials(config.LoadRootKey())
	if creds.Internal == "" {
		log.Error("CELLHIVE_ROOT_KEY is required (or CELLHIVE_ALLOW_INSECURE_DEFAULTS=1 for local use)")
		os.Exit(1)
	}
	cellToken := creds.Internal
	addr := getenv("CELLHIVE_DO_ADDR", "*:8788")
	nodeID := getenv("CELLHIVE_DO_NODE", hostname())
	advertise := getenv("CELLHIVE_DO_ADVERTISE", localURL(addr))
	preventEviction, err := boolEnv("CELLHIVE_DO_PREVENT_EVICTION", true)
	if err != nil {
		log.Error("invalid CELLHIVE_DO_PREVENT_EVICTION", "err", err)
		os.Exit(1)
	}
	tenantLogCapture, err := tenantLogCapture()
	if err != nil {
		log.Error("invalid CELLHIVE_TENANT_LOG_CAPTURE", "err", err)
		os.Exit(1)
	}
	dataDir := getenv("CELLHIVE_DATA_DIR", "./.cellhive/data")
	runtimeDir := filepath.Join(runtimeRoot(), "do-runtime")
	// Local DO storage is a disposable working copy; the bucket/cell-agent keep
	// the authority (ADR-077). Always under DATA_DIR.
	diskDir := filepath.Join(dataDir, "do")
	platformJS := getenv("CELLHIVE_DO_RUNTIME_JS", "workerd/do-runtime")
	gateURL := ""
	if *gate {
		gateURL = getenv("CELLHIVE_DO_GATE_URL", localURL(opts.Listen))
	}

	var spool *runtimelog.Spool
	if !*renderOnly && !*gate {
		var err error
		spool, err = runtimelog.OpenSpool(runtimelog.SpoolConfig{Dir: getenv("CELLHIVE_LOG_DIR", filepath.Join(runtimeRoot(), "logs")), Stream: "do-runtime", Endpoint: os.Getenv("CELLHIVE_OTLP_ENDPOINT")})
		if err != nil {
			log.Error("open log spool", "err", err)
			os.Exit(1)
		}
		defer func() {
			c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_ = spool.Close(c)
		}()
	}
	runtimeCfg := doruntime.Config{
		LogSpool: spool,
		CellURL:  cellURL,
		// DO facets 每次 facade 调用都要现签 binding JWT；漏了这个字段，
		// workerd 的 CELLHIVE_HOST_BINDING_SIGNING_KEY 就是空串，mintJWT 抛
		// "invalid base64url"，DO 内的 binding 调用（如 SessionDO → SchedulerDO）全 500。
		BindingSigningKey: creds.Binding,
		DoTicketSecret:    creds.DoTicket,
		DoLeaseS:          doLeaseSeconds(),
		DOObjectIndex:     envTrue("CELLHIVE_DO_OBJECT_INDEX"),
		AIURL:             getenv("CELLHIVE_AI_URL", ""),
		AIKey:             getenv("CELLHIVE_AI_KEY", ""),
		ImagesRuntimeURL:  strings.TrimRight(getenv("CELLHIVE_DISPATCH_URL", ""), "/"),
		ImagesPublicURL:   strings.TrimRight(getenv("CELLHIVE_IMAGES_PUBLIC_URL", ""), "/"),
		CellToken:         cellToken,
		LogToken:          creds.Log,
		DisableTenantLogs: !tenantLogCapture,
		TailCapture:       strings.TrimSpace(getenv("CELLHIVE_TAIL_CAPTURE", "all")),
		LogCaptureURLs:    splitURLs(getenv("CELLHIVE_LOG_REGISTER_URLS", cellURL)),
		Addr:              addr,
		DiskDir:           diskDir,
		PlatformJS:        platformJS,
		NodeID:            nodeID,
		Advertise:         advertise,
		PreventEviction:   preventEviction,
		GateURL:           gateURL,
		PagingLifecycle:   *gate || os.Getenv("CELLHIVE_DO_PAGING_URL") != "",
		OutboundAllow:     outboundAllow(),
	}
	if base := os.Getenv("CELLHIVE_OPENSANDBOX_URL"); base != "" || os.Getenv("CELLHIVE_OPENSANDBOX_KEY") != "" {
		client, err := opensandbox.New(base, os.Getenv("CELLHIVE_OPENSANDBOX_KEY"))
		if err != nil {
			log.Error("configure OpenSandbox", "err", err)
			os.Exit(1)
		}
		if err := client.ConfigureRegistry(os.Getenv("CELLHIVE_SANDBOX_REGISTRY_HOST"), os.Getenv("CELLHIVE_SANDBOX_REGISTRY_PULL_USERNAME"), os.Getenv("CELLHIVE_SANDBOX_REGISTRY_PULL_PASSWORD")); err != nil {
			log.Error("configure OpenSandbox registry", "err", err)
			os.Exit(1)
		}
		binary, err := os.ReadFile(getenv("CELLHIVE_SANDBOX_EXEC", "/usr/local/bin/cellhive-sandbox-exec"))
		if err != nil {
			log.Error("read sandbox process relay", "err", err)
			os.Exit(1)
		}
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			log.Error("listen for sandbox operations", "err", err)
			os.Exit(1)
		}
		runtimeCfg.SandboxURL = listener.Addr().String()
		server := &http.Server{
			Handler:           &opensandbox.Handler{Client: client, Token: cellToken, Binary: binary},
			ReadHeaderTimeout: 5 * time.Second,
		}
		defer server.Close()
		go func() {
			if err := server.Serve(listener); err != nil && err != http.ErrServerClosed {
				log.Error("sandbox adapter stopped", "err", err)
			}
		}()
	}
	capnpPath, err := doruntime.Render(runtimeDir, runtimeCfg)
	if err != nil {
		log.Error("render config", "err", err)
		os.Exit(1)
	}
	childEnv, err := doruntime.WorkerdEnv(runtimeCfg)
	if err != nil {
		log.Error("build workerd environment", "err", err)
		os.Exit(1)
	}
	if *renderOnly {
		// Diagnostic mode never starts workerd or the gate.
		fmt.Println(capnpPath)
		return
	}
	if *gate {
		runSupervisor(runtimeCfg, capnpPath, opts)
		return
	}
	workerd, err := doruntime.FindWorkerd()
	if err != nil {
		log.Error("find workerd", "err", err)
		os.Exit(1)
	}

	signalCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	registeredURL := advertise
	if !strings.HasPrefix(registeredURL, "http://") && !strings.HasPrefix(registeredURL, "https://") {
		registeredURL = "http://" + registeredURL
	}
	go runtimelog.RegisterLoop(signalCtx, getenv("CELLHIVE_LOG_REGISTER_URLS", cellURL), cellToken, []string{registeredURL})
	runCtx, cancelRun := context.WithCancel(runtimelog.WithSpool(context.Background(), spool))
	defer cancelRun()
	log.Info("do-runtime starting", "workerd", workerd, "config", capnpPath, "addr", addr,
		"disk", diskDir, "cell", cellURL, "node", nodeID, "resident", preventEviction)

	// Lease renewal loop (local 127.0.0.1; never a service alias, ADR-078).
	go doruntime.RenewLoop(signalCtx, localURL(addr), cellToken, doruntime.RenewEvery,
		func(err error) { log.Warn("do renew failed", "err", err) })
	// On shutdown, drain (stop new work, wait in-flight, release leases) then
	// exit — killing workerd directly rather than relying on a graceful window.
	go func() {
		err := shutdownAfter(signalCtx, func() error {
			return doruntime.Drain(localURL(addr), cellToken)
		}, cancelRun)
		if err != nil {
			log.Warn("do drain failed; relying on lease expiry", "err", err)
			return
		}
		log.Info("do-runtime drained")
	}()

	if err := doruntime.Run(runCtx, workerd, capnpPath, childEnv); err != nil {
		log.Error("do-runtime exited", "err", err)
		os.Exit(1)
	}
}

// shutdownAfter keeps workerd alive while the host actor drains in-flight work
// and releases leases. cancelRun stops it only after drain finishes or times out.
func shutdownAfter(signalCtx context.Context, drain func() error, cancelRun context.CancelFunc) error {
	<-signalCtx.Done()
	err := drain()
	cancelRun()
	return err
}

// localURL turns a workerd listen address like "*:8788" into a local base URL.
func localURL(addr string) string {
	host, port, ok := strings.Cut(addr, ":")
	if !ok {
		return "http://127.0.0.1:8788"
	}
	if host == "" || host == "*" || host == "0.0.0.0" {
		host = "127.0.0.1"
	}
	return "http://" + host + ":" + port
}

func hostname() string {
	if h, err := os.Hostname(); err == nil && h != "" {
		return h
	}
	return "do-runtime"
}

func boolEnv(k string, def bool) (bool, error) {
	v, ok := os.LookupEnv(k)
	if !ok || v == "" {
		return def, nil
	}
	switch v {
	case "true":
		return true, nil
	case "false":
		return false, nil
	}
	return false, fmt.Errorf("%s must be exactly true or false, got %q", k, v)
}

func tenantLogCapture() (bool, error) {
	switch strings.ToLower(strings.TrimSpace(getenv("CELLHIVE_TENANT_LOG_CAPTURE", "on"))) {
	case "on":
		return true, nil
	case "off":
		return false, nil
	default:
		return false, fmt.Errorf("must be exactly on or off")
	}
}

// envTrue parses a boolean-ish env var the same way config.envBool does for
// cell-agent (true/1), so both sides agree on CELLHIVE_DO_OBJECT_INDEX.
func envTrue(k string) bool {
	v := os.Getenv(k)
	return v == "true" || v == "1"
}

// runtimeRoot is the base directory for disposable runtime scratch (capnp
// configs, workerd state). Defaults to $TMPDIR/cellhive; one knob for every
// runtime instead of a var per service (ADR-137).
func runtimeRoot() string {
	return getenv("CELLHIVE_RUNTIME_DIR", filepath.Join(os.TempDir(), "cellhive"))
}

// doLeaseSeconds renders CELLHIVE_DO_LEASE (Go duration, default 30s) as the
// whole-second string the DO host actor expects.
func doLeaseSeconds() string {
	d := envDuration("CELLHIVE_DO_LEASE", 30*time.Second)
	s := int64(d / time.Second)
	if s < 1 {
		s = 1
	}
	return strconv.FormatInt(s, 10)
}

func envDuration(k string, def time.Duration) time.Duration {
	if v := os.Getenv(k); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// outboundAllow parses CELLHIVE_TENANT_OUTBOUND (comma-separated workerd network
// categories: public|private|local). Empty = public only (ADR-130).
// envList parses a comma-separated environment variable into a list.

func outboundAllow() []string {
	raw := strings.TrimSpace(os.Getenv("CELLHIVE_TENANT_OUTBOUND"))
	if raw == "" {
		return nil
	}
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if p := strings.TrimSpace(part); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func splitURLs(value string) []string {
	var out []string
	for _, item := range strings.Split(value, ",") {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	return out
}
