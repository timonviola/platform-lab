// Command issue-token mints demo JWTs for mcp-gateway (dev/demo use only).
//
// Usage:
//
//	go run ./cmd/issue-token --subject alice --scopes read:erp,read:lakehouse
//	go run ./cmd/issue-token --subject admin-bot --scopes admin:replay --ttl 600
package main

import (
	"flag"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/paper-company/mcp-gateway/internal/auth"
	"github.com/paper-company/mcp-gateway/internal/config"
)

func main() {
	subject := flag.String("subject", "demo-user", "JWT subject (sub claim)")
	scopesFlag := flag.String("scopes", "", "comma-separated scopes, e.g. read:erp,read:lakehouse")
	ttlSeconds := flag.Int("ttl", 3600, "token time-to-live in seconds")
	flag.Parse()

	var scopes []string
	for _, s := range strings.Split(*scopesFlag, ",") {
		s = strings.TrimSpace(s)
		if s != "" {
			scopes = append(scopes, s)
		}
	}
	if len(scopes) == 0 {
		log.Fatal("--scopes is required (comma-separated, e.g. read:erp,read:lakehouse)")
	}

	cfg := config.Load()
	if cfg.JWTSecretIsDevFallback {
		fmt.Fprintln(flag.CommandLine.Output(), "WARNING: signing with the dev-only JWT secret fallback; this token will NOT verify against a deployment using the real k8s Secret")
	}

	issuer := auth.NewIssuer(cfg.JWTSecret)
	token, err := issuer.Issue(*subject, scopes, time.Duration(*ttlSeconds)*time.Second)
	if err != nil {
		log.Fatalf("issue token: %v", err)
	}
	fmt.Println(token)
}
