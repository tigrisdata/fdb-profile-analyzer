package testcert

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"os"
	"path/filepath"
	"testing"
)

func TestServerCertificateVerifiesForEveryHost(t *testing.T) {
	dir := t.TempDir()
	if err := Write(dir, Hosts); err != nil {
		t.Fatal(err)
	}

	caPEM, err := os.ReadFile(filepath.Join(dir, CAFile))
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		t.Fatal("CA file holds no certificate")
	}

	// The pair must load the way a TLS server loads it, which also proves the
	// key matches the certificate.
	pair, err := tls.LoadX509KeyPair(filepath.Join(dir, CertFile), filepath.Join(dir, KeyFile))
	if err != nil {
		t.Fatalf("certificate and key do not load as a pair: %v", err)
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}

	for _, host := range Hosts {
		_, err := leaf.Verify(x509.VerifyOptions{
			DNSName:   host,
			Roots:     roots,
			KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		})
		if err != nil {
			t.Errorf("certificate does not verify for %q: %v", host, err)
		}
	}
	if _, err := leaf.Verify(x509.VerifyOptions{DNSName: "elsewhere.example", Roots: roots}); err == nil {
		t.Error("certificate verifies for a host it was not issued for")
	}
}

func TestEnsureKeepsAnExistingSet(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "tls")
	created, err := Ensure(dir, Hosts)
	if err != nil || !created {
		t.Fatalf("first Ensure: created=%v err=%v, want a new set", created, err)
	}
	before, err := os.ReadFile(filepath.Join(dir, CAFile))
	if err != nil {
		t.Fatal(err)
	}

	created, err = Ensure(dir, Hosts)
	if err != nil || created {
		t.Fatalf("second Ensure: created=%v err=%v, want the set kept", created, err)
	}
	after, err := os.ReadFile(filepath.Join(dir, CAFile))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Error("Ensure replaced a complete set")
	}

	// A partial set is replaced whole: a lone CA cannot vouch for a server
	// certificate that is not there.
	if err := os.Remove(filepath.Join(dir, KeyFile)); err != nil {
		t.Fatal(err)
	}
	created, err = Ensure(dir, Hosts)
	if err != nil || !created {
		t.Fatalf("Ensure over a partial set: created=%v err=%v, want a new set", created, err)
	}
}
