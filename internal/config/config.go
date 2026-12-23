// Package config loads service configuration from the environment.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	DatabaseURL              string
	RpcURL                   string
	RegistryContract         string
	EscrowContract           string
	StartLedger              uint32
	PollSeconds              int
	ReconcileIntervalSeconds int // 0 = automatic periodic pass disabled
	Port                     string
	Host                     string
	AllowedOrigins           []string
	CacheMaxAge              int
	ReadinessMaxStaleSeconds int // how stale the indexer may be and still report ready
	DBConnectMaxWaitSeconds  int // how long to retry the initial DB connection on boot
	DBMaxConns               int32
	DBMaxConnLifetimeSeconds int

	// Per-endpoint-category request timeouts. A handler that has not finished
	// when its category's budget elapses gets a 504 instead of holding the
	// connection open indefinitely.
	RequestTimeoutShort  time.Duration // simple lookups (health, single row)
	RequestTimeoutMedium time.Duration // list queries
	RequestTimeoutLong   time.Duration // exports and analytics aggregates

	// SoftDeleteRetentionSeconds is how long a soft-deleted grant or institution
	// is kept before the automatic purge removes it for good. 0 disables purge.
	SoftDeleteRetentionSeconds int

	// WebhookURL, when set, receives every indexed activity as a JSON POST.
	// WebhookQueueSize bounds the in-memory delivery queue.
	WebhookURL       string
	WebhookQueueSize int

	// AdminToken, when set, is required as a bearer token on /api/admin routes.
	// Empty leaves them open (development only).
	AdminToken string
}

// Load reads configuration and fails fast on anything missing or malformed.
func Load() (Config, error) {
	c := Config{
		DatabaseURL:      os.Getenv("DATABASE_URL"),
		RpcURL:           os.Getenv("SOROBAN_RPC_URL"),
		RegistryContract: os.Getenv("REGISTRY_CONTRACT"),
		EscrowContract:   os.Getenv("ESCROW_CONTRACT"),
		Port:             getenv("PORT", "8080"),
		Host:             getenv("HOST", "0.0.0.0"),
	}
	if c.DatabaseURL == "" {
		return c, fmt.Errorf("DATABASE_URL is required")
	}
	if c.RpcURL == "" {
		return c, fmt.Errorf("SOROBAN_RPC_URL is required")
	}
	if c.RegistryContract == "" || c.EscrowContract == "" {
		return c, fmt.Errorf("REGISTRY_CONTRACT and ESCROW_CONTRACT are required")
	}

	var allowedOrigins []string
	if raw := os.Getenv("ALLOWED_ORIGINS"); raw != "" {
		for _, o := range strings.Split(raw, ",") {
			if o = strings.TrimSpace(o); o != "" {
				allowedOrigins = append(allowedOrigins, o)
			}
		}
	}

	poll, err := strconv.Atoi(getenv("POLL_SECONDS", "10"))
	if err != nil || poll < 1 {
		return c, fmt.Errorf("POLL_SECONDS must be a positive integer")
	}
	c.PollSeconds = poll

	start, err := strconv.ParseUint(getenv("START_LEDGER", "0"), 10, 32)
	if err != nil {
		return c, fmt.Errorf("START_LEDGER must be an unsigned 32-bit integer")
	}
	c.StartLedger = uint32(start)

	cacheAge, err := strconv.Atoi(getenv("CACHE_MAX_AGE", "5"))
	if err != nil || cacheAge < 0 {
		return c, fmt.Errorf("CACHE_MAX_AGE must be a non-negative integer (seconds)")
	}
	c.CacheMaxAge = cacheAge

	c.AllowedOrigins = allowedOrigins

	recInt, err := strconv.Atoi(getenv("RECONCILE_INTERVAL", "0"))
	if err != nil || recInt < 0 {
		return c, fmt.Errorf("RECONCILE_INTERVAL must be a non-negative integer (seconds)")
	}
	c.ReconcileIntervalSeconds = recInt

	// The readiness probe reports not-ready once the indexer has not advanced
	// for this long. The default leaves generous headroom over the 10s poll so
	// a single slow RPC round-trip does not flap readiness, while still catching
	// a genuinely wedged or dead indexer loop.
	readyStale, err := strconv.Atoi(getenv("READINESS_MAX_STALE_SECONDS", "120"))
	if err != nil || readyStale < 1 {
		return c, fmt.Errorf("READINESS_MAX_STALE_SECONDS must be a positive integer (seconds)")
	}
	c.ReadinessMaxStaleSeconds = readyStale

	// How long to keep retrying the initial database connection on boot before
	// giving up. A host that provisions the database alongside the service can
	// start the service first, so a brief retry rides out the gap instead of
	// crash-looping. 0 fails fast on the first attempt.
	dbWait, err := strconv.Atoi(getenv("DB_CONNECT_MAX_WAIT_SECONDS", "60"))
	if err != nil || dbWait < 0 {
		return c, fmt.Errorf("DB_CONNECT_MAX_WAIT_SECONDS must be a non-negative integer (seconds)")
	}
	c.DBConnectMaxWaitSeconds = dbWait

	dbMaxConns, err := strconv.Atoi(getenv("DB_MAX_CONNS", "4"))
	if err != nil || dbMaxConns < 1 {
		return c, fmt.Errorf("DB_MAX_CONNS must be a positive integer")
	}
	c.DBMaxConns = int32(dbMaxConns)

	dbMaxLife, err := strconv.Atoi(getenv("DB_MAX_CONN_LIFETIME_SECONDS", "3600"))
	if err != nil || dbMaxLife < 0 {
		return c, fmt.Errorf("DB_MAX_CONN_LIFETIME_SECONDS must be a non-negative integer")
	}
	c.DBMaxConnLifetimeSeconds = dbMaxLife

	short, err := parseMillisEnv("REQUEST_TIMEOUT_SHORT_MS", 2000)
	if err != nil {
		return c, err
	}
	c.RequestTimeoutShort = time.Duration(short) * time.Millisecond

	medium, err := parseMillisEnv("REQUEST_TIMEOUT_MEDIUM_MS", 5000)
	if err != nil {
		return c, err
	}
	c.RequestTimeoutMedium = time.Duration(medium) * time.Millisecond

	long, err := parseMillisEnv("REQUEST_TIMEOUT_LONG_MS", 30000)
	if err != nil {
		return c, err
	}
	c.RequestTimeoutLong = time.Duration(long) * time.Millisecond

	// Default retention is 30 days: long enough to notice and restore an
	// accidental deletion, short enough that purged rows do not accumulate.
	retention, err := strconv.Atoi(getenv("SOFT_DELETE_RETENTION_SECONDS", "2592000"))
	if err != nil || retention < 0 {
		return c, fmt.Errorf("SOFT_DELETE_RETENTION_SECONDS must be a non-negative integer (seconds)")
	}
	c.SoftDeleteRetentionSeconds = retention

	c.AdminToken = os.Getenv("ADMIN_TOKEN")

	c.WebhookURL = os.Getenv("WEBHOOK_URL")
	webhookSize, err := strconv.Atoi(getenv("WEBHOOK_QUEUE_SIZE", "1000"))
	if err != nil || webhookSize < 1 {
		return c, fmt.Errorf("WEBHOOK_QUEUE_SIZE must be a positive integer")
	}
	c.WebhookQueueSize = webhookSize

	return c, nil
}

// parseMillisEnv reads a positive timeout in milliseconds.
func parseMillisEnv(key string, fallback int) (int, error) {
	n, err := strconv.Atoi(getenv(key, strconv.Itoa(fallback)))
	if err != nil || n < 1 {
		return 0, fmt.Errorf("%s must be a positive integer (milliseconds)", key)
	}
	return n, nil
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
