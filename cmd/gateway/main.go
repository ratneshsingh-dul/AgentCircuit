package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/ratneshsingh-dul/AgentCircuit/internal/api"
	"github.com/ratneshsingh-dul/AgentCircuit/internal/runtime"
	"github.com/ratneshsingh-dul/AgentCircuit/internal/store"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, logger, os.Args[1:]); err != nil {
		logger.Error("AgentCircuit stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger, args []string) error {
	if len(args) == 1 && args[0] == "check-provider" {
		return checkLocalProvider(ctx, logger)
	}
	if len(args) > 1 || (len(args) == 1 && args[0] != "migrate") {
		return errors.New("usage: gateway [migrate|check-provider]")
	}
	migrate := len(args) == 1
	dsnKey := "DATABASE_URL"
	if migrate {
		dsnKey = "ADMIN_DATABASE_URL"
	}
	dsn := os.Getenv(dsnKey)
	if dsn == "" {
		return fmt.Errorf("%s is required", dsnKey)
	}

	startup, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	st, err := store.Open(startup, dsn)
	if err != nil {
		return errors.New("could not connect to PostgreSQL")
	}
	defer st.Close()
	if migrate {
		if err := st.Migrate(startup, os.Getenv("DATABASE_SERVICE_ROLE")); err != nil {
			return err
		}
		if tenant := os.Getenv("SEED_TENANT_ID"); tenant != "" {
			if !api.ValidUUID(tenant) {
				return errors.New("SEED_TENANT_ID must be a lowercase UUID")
			}
			return st.SeedTenant(startup, tenant)
		}
		return nil
	}
	if err := st.Ready(startup); err != nil {
		return err
	}
	principals, err := readPrincipals(os.Getenv("TENANT_TOKEN_DIGESTS"))
	if err != nil {
		return err
	}
	var approvers []api.Principal
	if raw := os.Getenv("APPROVER_TOKEN_DIGESTS"); raw != "" {
		approvers, err = readPrincipals(raw)
		if err != nil {
			return fmt.Errorf("invalid APPROVER_TOKEN_DIGESTS: %w", err)
		}
		for _, approver := range approvers {
			for _, principal := range principals {
				if approver.TokenDigest == principal.TokenDigest {
					return errors.New("approver and session credentials must be distinct")
				}
			}
		}
	}
	local, err := loadLocalProvider()
	if err != nil {
		return err
	}
	if local != nil {
		defer local.client.Close()
	}
	st, chatModel, err := configureChat(st, local, os.Getenv("GUARD_REPLY_KEY_HEX"))
	if err != nil {
		return err
	}
	policyHash, err := runtime.Digest("invoice-fixture-policy-v1")
	if err != nil {
		return err
	}
	addr := os.Getenv("LISTEN_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8080"
	}
	server := &http.Server{Addr: addr, Handler: api.New(st, principals, policyHash, chatModel, logger, approvers...),
		BaseContext:       func(net.Listener) context.Context { return ctx },
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
		WriteTimeout: 115 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16 * 1024}
	workerCtx, stopWorker := context.WithCancel(ctx)
	var workers sync.WaitGroup
	workers.Add(1)
	go func() {
		defer workers.Done()
		runInvoiceWorker(workerCtx, logger, principals, 5*time.Second, func(ctx context.Context, tenant string) error {
			if _, err := st.TickFixture(ctx, tenant); err != nil {
				return err
			}
			return st.TickApproval(ctx, tenant)
		})
	}()
	if local != nil {
		workers.Add(1)
		go func() {
			defer workers.Done()
			runInvoiceWorker(workerCtx, logger, principals, 100*time.Second, func(ctx context.Context, tenant string) error {
				return st.TickLocalInvoice(ctx, tenant, local.summarize)
			})
		}()
	}
	defer func() {
		stopWorker()
		workers.Wait()
	}()
	errs := make(chan error, 1)
	go func() { errs <- server.ListenAndServe() }()
	logger.Info("AgentCircuit starting", "address", addr)
	select {
	case err := <-errs:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return server.Shutdown(shutdown)
	}
	return nil
}

func readPrincipals(raw string) ([]api.Principal, error) {
	var records map[string]string
	if err := json.Unmarshal([]byte(raw), &records); err != nil || len(records) == 0 {
		return nil, errors.New("TENANT_TOKEN_DIGESTS must map SHA-256 token digests to tenant UUIDs")
	}
	principals := make([]api.Principal, 0, len(records))
	for key, tenant := range records {
		digest, err := hex.DecodeString(key)
		if err != nil || len(digest) != sha256.Size || hex.EncodeToString(digest) != key || !api.ValidUUID(tenant) {
			return nil, errors.New("invalid tenant token digest or tenant UUID")
		}
		principals = append(principals, api.Principal{TenantID: tenant, TokenDigest: [sha256.Size]byte(digest)})
	}
	return principals, nil
}

func runInvoiceWorker(ctx context.Context, logger *slog.Logger, principals []api.Principal, timeout time.Duration, advance func(context.Context, string) error) {
	tenants := make(map[string]struct{}, len(principals))
	for _, principal := range principals {
		tenants[principal.TenantID] = struct{}{}
	}
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for tenant := range tenants {
				tick, cancel := context.WithTimeout(ctx, timeout)
				err := advance(tick, tenant)
				cancel()
				if err != nil && ctx.Err() == nil {
					logger.Error("invoice workflow transition failed")
				}
			}
		}
	}
}
