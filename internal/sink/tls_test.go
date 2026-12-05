package sink

import (
	"crypto/x509"
	"encoding/pem"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pboros/fdb-profile-analyzer/internal/config"
	"github.com/pboros/fdb-profile-analyzer/internal/testcert"
)

func TestTLSConfig(t *testing.T) {
	dir := t.TempDir()
	if err := testcert.Write(dir, testcert.Hosts); err != nil {
		t.Fatal(err)
	}
	caFile := filepath.Join(dir, testcert.CAFile)

	t.Run("plaintext unless secure", func(t *testing.T) {
		tc, err := tlsConfig(config.ClickHouse{})
		if err != nil || tc != nil {
			t.Fatalf("tlsConfig = %v, %v; want nil, nil", tc, err)
		}
	})

	t.Run("system roots without a CA file", func(t *testing.T) {
		tc, err := tlsConfig(config.ClickHouse{Secure: true})
		if err != nil {
			t.Fatal(err)
		}
		if tc == nil || tc.RootCAs != nil || tc.InsecureSkipVerify {
			t.Fatalf("want verification against the system roots, got %+v", tc)
		}
	})

	t.Run("the CA file replaces the system roots", func(t *testing.T) {
		tc, err := tlsConfig(config.ClickHouse{Secure: true, CAFile: caFile})
		if err != nil {
			t.Fatal(err)
		}
		if tc.InsecureSkipVerify {
			t.Fatal("verification skipped")
		}
		leaf := parseCert(t, filepath.Join(dir, testcert.CertFile))
		if _, err := leaf.Verify(x509.VerifyOptions{DNSName: "localhost", Roots: tc.RootCAs}); err != nil {
			t.Errorf("server certificate does not verify against the CA file's roots: %v", err)
		}
	})

	t.Run("a missing CA file is an error", func(t *testing.T) {
		_, err := tlsConfig(config.ClickHouse{Secure: true, CAFile: filepath.Join(dir, "absent.crt")})
		if err == nil || !strings.Contains(err.Error(), "clickhouse.ca_file") {
			t.Fatalf("want an error naming clickhouse.ca_file, got %v", err)
		}
	})

	t.Run("a CA file without certificates is an error", func(t *testing.T) {
		// A private key is PEM, but trusts nobody.
		_, err := tlsConfig(config.ClickHouse{Secure: true, CAFile: filepath.Join(dir, testcert.KeyFile)})
		if err == nil || !strings.Contains(err.Error(), "no PEM certificates") {
			t.Fatalf("want a no-certificates error, got %v", err)
		}
	})
}

func TestPortHint(t *testing.T) {
	cases := []struct {
		address string
		secure  bool
		want    string
	}{
		{"ch:9440", false, "clickhouse.secure"},
		{"ch:9000", true, "TLS port"},
		{"ch:9000", false, ""},
		{"ch:9440", true, ""},
		{"ch:19440", false, ""},
		{"no-port", false, ""},
	}
	for _, tc := range cases {
		got := portHint(config.ClickHouse{Address: tc.address, Secure: tc.secure})
		if tc.want == "" && got != "" || !strings.Contains(got, tc.want) {
			t.Errorf("portHint(%s, secure=%v) = %q, want it to mention %q", tc.address, tc.secure, got, tc.want)
		}
	}
}

func parseCert(t *testing.T, path string) *x509.Certificate {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	block, _ := pem.Decode(b)
	if block == nil {
		t.Fatalf("%s holds no PEM block", path)
	}
	c, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	return c
}
