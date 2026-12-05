//go:build integration

package integration

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"

	"github.com/pboros/fdb-profile-analyzer/internal/loadgen"
	"github.com/pboros/fdb-profile-analyzer/internal/sink"
)

// TestClickHouseOverTLS covers the daemon's TLS connection as an operator
// configures it: the native protocol on the TLS port, the server's
// certificate verified against a private CA (clickhouse.ca_file), and the
// client logging in with a username and password — no client certificate.
func TestClickHouseOverTLS(t *testing.T) {
	ctx := context.Background()
	cfg := chTLSConfig(t)

	t.Run("password login over a verified connection", func(t *testing.T) {
		conn, err := sink.Open(ctx, cfg)
		if err != nil {
			t.Fatalf("connecting over TLS to %s: %v", cfg.Address, err)
		}
		t.Cleanup(func() { conn.Close() })

		if user := scalar[string](t, conn, "SELECT currentUser()"); user != cfg.Username {
			t.Errorf("logged in as %q, want %q", user, cfg.Username)
		}

		// The server's own record of the session, so a test bed that
		// somehow answered in plaintext on this port could not pass.
		qid := fmt.Sprintf("it-tls-%s", runID)
		if err := conn.Exec(clickhouse.Context(ctx, clickhouse.WithQueryID(qid)), "SELECT 1"); err != nil {
			t.Fatal(err)
		}
		if err := conn.Exec(ctx, "SYSTEM FLUSH LOGS"); err != nil {
			t.Fatal(err)
		}
		secure := scalar[uint8](t, conn,
			"SELECT is_secure FROM system.query_log WHERE query_id = ? AND type = 'QueryFinish'", qid)
		if secure != 1 {
			t.Errorf("ClickHouse logged the session as is_secure=%d, want 1", secure)
		}
	})

	t.Run("profile rows are written over TLS", func(t *testing.T) {
		conn, err := sink.Open(ctx, cfg)
		if err != nil {
			t.Fatalf("connecting over TLS to %s: %v", cfg.Address, err)
		}
		t.Cleanup(func() { conn.Close() })

		pfx := testPfx + "tls"
		rep := generate(t, loadgen.ModeHotspot, func(c *loadgen.Config) {
			c.Prefixes = []string{pfx}
			c.HotOps, c.WarmOps, c.ColdKeys = 6, 2, 4
		})
		ingestUntilVia(t, cfg, []string{pfx}, nil, 90*time.Second, func() error {
			got := scalar[uint64](t, conn,
				"SELECT count() FROM "+chDB+".operations WHERE op_type = 'get' AND key = ?", rep.Hotspot.HotKey)
			if int(got) != rep.Hotspot.HotOps {
				return fmt.Errorf("hot key reads = %d, want %d", got, rep.Hotspot.HotOps)
			}
			return nil
		})
	})

	t.Run("a certificate from an untrusted CA is refused", func(t *testing.T) {
		// Without ca_file the system's roots apply, and no public CA issued
		// the test bed's certificate: the connection must fail rather than
		// fall back to trusting whoever answered.
		untrusted := cfg
		untrusted.CAFile = ""
		conn, err := sink.Open(ctx, untrusted)
		if err == nil {
			conn.Close()
			t.Fatal("connected to a server whose certificate no trusted CA issued")
		}
		var unknown x509.UnknownAuthorityError
		if !errors.As(err, &unknown) {
			t.Fatalf("want an unknown-authority error, got %v", err)
		}
	})
}
