// Package config centralizes environment-driven configuration for mcp-gateway.
// Defaults target the in-cluster service DNS names from docs/contracts.md.
package config

import (
	"os"
	"strconv"
	"time"
)

// Scope names, as defined in docs/contracts.md.
const (
	ScopeReadERP       = "read:erp"
	ScopeReadLakehouse = "read:lakehouse"
	ScopeWriteERP      = "write:erp"
	ScopeAdminReplay   = "admin:replay"
)

// RateLimitsPerMinute is the per-subject budget for each scope. Budgets shrink
// as blast radius grows: reads are cheap, writes and replays are not.
var RateLimitsPerMinute = map[string]int{
	ScopeReadERP:       60,
	ScopeReadLakehouse: 30,
	ScopeWriteERP:      10,
	ScopeAdminReplay:   5,
}

// Config holds all runtime configuration, read once at startup.
type Config struct {
	ListenAddr             string
	ERPCoreURL             string
	TrinoURL               string
	JWTSecret              string
	JWTSecretIsDevFallback bool
	AuditDBPath            string
	LakehouseMaxRows       int
	LakehouseQueryTimeout  time.Duration
	SchemasDir             string
}

// jwtSecretFilePath is the path mounted from the k8s Secret "gateway/mcp-jwt-secret"
// (see k8s/base/mcp-gateway/secret.yaml). A file mount keeps the secret out of
// the pod spec and the process environment.
const jwtSecretFilePath = "/etc/mcp-gateway/secret/jwt-secret"

// devInsecureDefaultSecret is used ONLY when neither the mounted secret file
// nor MCP_JWT_SECRET_DEV_FALLBACK is present. Never use in prod.
const devInsecureDefaultSecret = "dev-insecure-secret-change-me"

// Load reads configuration from (in priority order for the JWT secret):
//  1. the mounted k8s Secret file at /etc/mcp-gateway/secret/jwt-secret (production path)
//  2. the MCP_JWT_SECRET_DEV_FALLBACK env var (explicitly dev-only, local runs without k8s)
//  3. a hardcoded insecure default (local smoke-testing only)
func Load() Config {
	cfg := Config{
		ListenAddr:            getEnv("MCP_LISTEN_ADDR", ":7331"),
		ERPCoreURL:            getEnv("ERP_CORE_URL", "http://erp-core.erp.svc.cluster.local:8080"),
		TrinoURL:              getEnv("TRINO_URL", "http://trino.lakehouse.svc.cluster.local:8080"),
		AuditDBPath:           getEnv("MCP_AUDIT_DB_PATH", "audit.db"),
		LakehouseMaxRows:      getEnvInt("MCP_LAKEHOUSE_MAX_ROWS", 500),
		LakehouseQueryTimeout: time.Duration(getEnvInt("MCP_LAKEHOUSE_QUERY_TIMEOUT_S", 10)) * time.Second,
		SchemasDir:            getEnv("MCP_SCHEMAS_DIR", "../event-backbone/schemas"),
	}

	if secret, err := os.ReadFile(jwtSecretFilePath); err == nil {
		cfg.JWTSecret = trimNewline(string(secret))
		return cfg
	}
	if dev, ok := os.LookupEnv("MCP_JWT_SECRET_DEV_FALLBACK"); ok && dev != "" {
		cfg.JWTSecret = dev
		cfg.JWTSecretIsDevFallback = true
		return cfg
	}
	cfg.JWTSecret = devInsecureDefaultSecret
	cfg.JWTSecretIsDevFallback = true
	return cfg
}

func getEnv(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	if v, ok := os.LookupEnv(key); ok {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func trimNewline(s string) string {
	for len(s) > 0 && (s[len(s)-1] == '\n' || s[len(s)-1] == '\r') {
		s = s[:len(s)-1]
	}
	return s
}
