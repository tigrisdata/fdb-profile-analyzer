// Package testcert issues the test bed's TLS material: a throwaway CA, and a
// server certificate it signs for ClickHouse's TLS port. Test-bed tooling and
// tests use it; nothing the daemon runs imports it.
package testcert

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io/fs"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"time"
)

// The files Write puts in its directory. Only the CA's certificate is kept:
// its key is discarded once the server certificate is signed, so nothing can
// issue further certificates the test bed's clients would trust.
const (
	CAFile   = "ca.crt"
	CertFile = "server.crt"
	KeyFile  = "server.key"
)

// Hosts are the names the server certificate is valid for: how the host
// reaches the test bed's ClickHouse through its published port, and how a
// container on the compose network reaches it by service name.
var Hosts = []string{"localhost", "127.0.0.1", "::1", "clickhouse"}

// Ensure writes a fresh CA and server certificate into dir unless all three
// files are already there, and reports whether it wrote them. Keeping an
// existing set means re-running `make testenv_up` against a running test bed
// cannot leave ClickHouse serving one certificate while the CA on disk is for
// another.
func Ensure(dir string, hosts []string) (bool, error) {
	present := 0
	for _, name := range []string{CAFile, CertFile, KeyFile} {
		switch _, err := os.Stat(filepath.Join(dir, name)); {
		case err == nil:
			present++
		case !errors.Is(err, fs.ErrNotExist):
			return false, err
		}
	}
	if present == 3 {
		return false, nil
	}
	return true, Write(dir, hosts)
}

// Write issues a new CA and a server certificate for hosts (DNS names or IP
// addresses), and writes them into dir, replacing whatever is there.
func Write(dir string, hosts []string) error {
	// Back-dated an hour: the host and the docker VM's clocks can disagree
	// by enough to make a just-issued certificate "not yet valid".
	notBefore := time.Now().Add(-time.Hour)
	notAfter := notBefore.Add(365 * 24 * time.Hour)

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          serial(),
		Subject:               pkix.Name{CommonName: "fdb-profile-analyzer test bed CA"},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		IsCA:                  true,
		BasicConstraintsValid: true,
		MaxPathLenZero:        true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		return fmt.Errorf("creating CA certificate: %w", err)
	}
	ca, err := x509.ParseCertificate(caDER)
	if err != nil {
		return err
	}

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	tmpl := &x509.Certificate{
		SerialNumber: serial(),
		Subject:      pkix.Name{CommonName: hosts[0]},
		NotBefore:    notBefore,
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	for _, h := range hosts {
		if ip := net.ParseIP(h); ip != nil {
			tmpl.IPAddresses = append(tmpl.IPAddresses, ip)
		} else {
			tmpl.DNSNames = append(tmpl.DNSNames, h)
		}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, &key.PublicKey, caKey)
	if err != nil {
		return fmt.Errorf("creating server certificate: %w", err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return err
	}

	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	// Every file world-readable, the key included: ClickHouse runs as its own
	// uid inside the container, and on a Linux host a bind-mounted 0600 file
	// owned by the host user is unreadable to it. A test-bed key protects
	// nothing.
	files := []struct {
		name, block string
		der         []byte
	}{
		{CAFile, "CERTIFICATE", caDER},
		{CertFile, "CERTIFICATE", der},
		{KeyFile, "PRIVATE KEY", keyDER},
	}
	for _, f := range files {
		b := pem.EncodeToMemory(&pem.Block{Type: f.block, Bytes: f.der})
		if err := os.WriteFile(filepath.Join(dir, f.name), b, 0o644); err != nil {
			return err
		}
	}
	return nil
}

func serial() *big.Int {
	n, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	if err != nil {
		panic(err) // crypto/rand does not fail on supported platforms
	}
	return n
}
