package ca

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// Authority manages the local agt Root CA and dynamically mints leaf TLS certificates.
type Authority struct {
	dir        string
	certPath   string
	bundlePath string
	keyPath    string
	rootCert   *x509.Certificate
	rootKey    *ecdsa.PrivateKey
	rootPEM    []byte

	mu    sync.RWMutex
	cache map[string]*tls.Certificate

	trustMu      sync.Mutex
	trusted      bool
	trustChecked time.Time
}

// trustCacheTTL bounds how often IsTrustedDarwin shells out to `security`; the
// daemon's status endpoint is polled every few dozen ms by `agt up`/`down`.
const trustCacheTTL = 10 * time.Second

// LoadOrCreate loads an existing Root CA from dir or creates a new ECDSA P-256 Root CA.
// Enforces 0700 on dir and 0600 on rootCA-key.pem.
func LoadOrCreate(dir string) (*Authority, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("mkdir ca dir: %w", err)
	}
	_ = os.Chmod(dir, 0o700)

	certPath := filepath.Join(dir, "rootCA.pem")
	keyPath := filepath.Join(dir, "rootCA-key.pem")

	certBytes, certErr := os.ReadFile(certPath)
	keyBytes, keyErr := os.ReadFile(keyPath)

	if certErr == nil && keyErr == nil {
		fi, err := os.Stat(keyPath)
		if err != nil {
			return nil, err
		}
		if fi.Mode().Perm()&0o077 != 0 {
			// Tighten private key permissions automatically if needed, then verify.
			if err := os.Chmod(keyPath, 0o600); err != nil {
				return nil, fmt.Errorf("insecure CA key permissions (%o) and chmod failed: %w", fi.Mode().Perm(), err)
			}
		}
		return parseAuthority(dir, certPath, keyPath, certBytes, keyBytes)
	}

	return createAuthority(dir, certPath, keyPath)
}

func createAuthority(dir, certPath, keyPath string) (*Authority, error) {
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("generate CA key: %w", err)
	}

	serial, err := randomSerial()
	if err != nil {
		return nil, err
	}

	pubBytes, err := x509.MarshalPKIXPublicKey(&priv.PublicKey)
	if err != nil {
		return nil, err
	}
	ski := sha256.Sum256(pubBytes)

	now := time.Now().Add(-5 * time.Minute)
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			Organization: []string{"agt Local CA"},
			CommonName:   "agt Local Root CA",
		},
		NotBefore:             now,
		NotAfter:              now.AddDate(10, 0, 0),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLen:            1,
		SubjectKeyId:          ski[:20],
	}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		return nil, fmt.Errorf("create root cert: %w", err)
	}

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		return nil, err
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})

	if err := writeFileAtomic(keyPath, keyPEM, 0o600); err != nil {
		return nil, fmt.Errorf("write rootCA-key.pem: %w", err)
	}
	if err := writeFileAtomic(certPath, certPEM, 0o644); err != nil {
		return nil, fmt.Errorf("write rootCA.pem: %w", err)
	}

	return parseAuthority(dir, certPath, keyPath, certPEM, keyPEM)
}

func parseAuthority(dir, certPath, keyPath string, certPEM, keyPEM []byte) (*Authority, error) {
	cBlock, _ := pem.Decode(certPEM)
	if cBlock == nil {
		return nil, errors.New("invalid PEM in rootCA.pem")
	}
	rootCert, err := x509.ParseCertificate(cBlock.Bytes)
	if err != nil {
		return nil, fmt.Errorf("parse root cert: %w", err)
	}

	kBlock, _ := pem.Decode(keyPEM)
	if kBlock == nil {
		return nil, errors.New("invalid PEM in rootCA-key.pem")
	}
	rootKey, err := x509.ParseECPrivateKey(kBlock.Bytes)
	if err != nil {
		return nil, fmt.Errorf("parse root key: %w", err)
	}

	bundlePath := ensureCABundle(dir, certPath, certPEM)

	return &Authority{
		dir:        dir,
		certPath:   certPath,
		bundlePath: bundlePath,
		keyPath:    keyPath,
		rootCert:   rootCert,
		rootKey:    rootKey,
		rootPEM:    certPEM,
		cache:      make(map[string]*tls.Certificate),
	}, nil
}

// ensureCABundle writes ca-bundle.pem combining the OS system root CA bundle
// (/etc/ssl/cert.pem + macOS System.keychain roots if any) with agt's rootCA.pem.
// Tools that honor SSL_CERT_FILE, REQUESTS_CA_BUNDLE, or CURL_CA_BUNDLE replace the entire
// system root store rather than appending to it, so they require a combined bundle to verify
// non-MITM passthrough TLS hosts (e.g. cloudcode-pa.googleapis.com, github.com) alongside MITM hosts.
func ensureCABundle(dir, fallbackCertPath string, rootPEM []byte) string {
	sysPaths := []string{
		"/etc/ssl/cert.pem",
		"/etc/ssl/certs/ca-certificates.crt",
	}
	var sysPEM []byte
	for _, p := range sysPaths {
		if b, err := os.ReadFile(p); err == nil && len(b) > 0 {
			sysPEM = b
			break
		}
	}
	if len(sysPEM) == 0 {
		return fallbackCertPath
	}

	bundlePath := filepath.Join(dir, "ca-bundle.pem")
	// Fast path: if ca-bundle.pem already exists, is larger than sysPEM, and ends with rootPEM, keep it.
	if existing, err := os.ReadFile(bundlePath); err == nil &&
		len(existing) > len(sysPEM) &&
		strings.HasSuffix(strings.TrimSpace(string(existing)), strings.TrimSpace(string(rootPEM))) {
		return bundlePath
	}

	var combined strings.Builder
	combined.Grow(len(sysPEM) + len(rootPEM) + 4096)
	combined.Write(sysPEM)
	if !strings.HasSuffix(string(sysPEM), "\n") {
		combined.WriteByte('\n')
	}

	// Include any custom enterprise/local root certificates from macOS System.keychain.
	if kcOut, err := exec.Command("/usr/bin/security", "find-certificate", "-a", "-p", "/Library/Keychains/System.keychain").Output(); err == nil && len(kcOut) > 0 {
		combined.Write(kcOut)
		if kcOut[len(kcOut)-1] != '\n' {
			combined.WriteByte('\n')
		}
	}

	combined.WriteString("# agt Local Root CA\n")
	combined.Write(rootPEM)
	if len(rootPEM) > 0 && rootPEM[len(rootPEM)-1] != '\n' {
		combined.WriteByte('\n')
	}

	if err := writeFileAtomic(bundlePath, []byte(combined.String()), 0o644); err != nil {
		return fallbackCertPath
	}
	return bundlePath
}

func (a *Authority) CertPath() string { return a.certPath }
func (a *Authority) BundlePath() string {
	if a.bundlePath != "" {
		return a.bundlePath
	}
	return a.certPath
}
func (a *Authority) KeyPath() string { return a.keyPath }
func (a *Authority) RootPEM() []byte { return append([]byte(nil), a.rootPEM...) }

// CertPool returns an *x509.CertPool containing this Root CA.
func (a *Authority) CertPool() *x509.CertPool {
	pool := x509.NewCertPool()
	pool.AddCert(a.rootCert)
	return pool
}

// LeafCert returns or dynamically mints a TLS leaf certificate for host (hostname or IP).
func (a *Authority) LeafCert(host string) (*tls.Certificate, error) {
	host = stripPort(strings.ToLower(strings.TrimSpace(host)))
	if host == "" {
		host = "localhost"
	}

	a.mu.RLock()
	cached, ok := a.cache[host]
	a.mu.RUnlock()
	if ok && cached.Leaf != nil && time.Now().Add(time.Hour).Before(cached.Leaf.NotAfter) {
		return cached, nil
	}

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	serial, err := randomSerial()
	if err != nil {
		return nil, err
	}

	now := time.Now().Add(-5 * time.Minute)
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			Organization: []string{"agt MITM Leaf"},
			CommonName:   host,
		},
		NotBefore:             now,
		NotAfter:              now.Add(7 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		AuthorityKeyId:        a.rootCert.SubjectKeyId,
	}

	if ip := net.ParseIP(host); ip != nil {
		tmpl.IPAddresses = []net.IP{ip}
	} else {
		tmpl.DNSNames = []string{host}
	}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, a.rootCert, &leafKey.PublicKey, a.rootKey)
	if err != nil {
		return nil, fmt.Errorf("mint leaf cert for %s: %w", host, err)
	}
	leafParsed, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, err
	}

	tlsCert := &tls.Certificate{
		Certificate: [][]byte{der, a.rootCert.Raw},
		PrivateKey:  leafKey,
		Leaf:        leafParsed,
	}

	a.mu.Lock()
	if len(a.cache) > 512 {
		a.cache = make(map[string]*tls.Certificate)
	}
	a.cache[host] = tlsCert
	a.mu.Unlock()

	return tlsCert, nil
}

// TLSConfigForHost returns a server *tls.Config advertising HTTP/2 + HTTP/1.1 for MITM handshakes.
func (a *Authority) TLSConfigForHost(defaultHost string) *tls.Config {
	return &tls.Config{
		MinVersion: tls.VersionTLS12,
		NextProtos: []string{"h2", "http/1.1"},
		GetCertificate: func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
			name := defaultHost
			if hello != nil && hello.ServerName != "" {
				name = hello.ServerName
			}
			return a.LeafCert(name)
		},
	}
}

// IsTrustedDarwin checks if rootCA.pem passes macOS `security verify-cert`.
// The result is cached for trustCacheTTL.
func (a *Authority) IsTrustedDarwin() bool {
	a.trustMu.Lock()
	defer a.trustMu.Unlock()
	if !a.trustChecked.IsZero() && time.Since(a.trustChecked) < trustCacheTTL {
		return a.trusted
	}
	cmd := exec.Command("/usr/bin/security", "verify-cert", "-c", a.certPath)
	a.trusted = cmd.Run() == nil
	a.trustChecked = time.Now()
	return a.trusted
}

// TrustDarwin installs rootCA.pem into the user's macOS login keychain as a trusted SSL root.
func (a *Authority) TrustDarwin() error {
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	loginKC := filepath.Join(home, "Library", "Keychains", "login.keychain-db")
	cmd := exec.Command("/usr/bin/security", "add-trusted-cert", "-d", "-r", "trustRoot", "-k", loginKC, a.certPath)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("security add-trusted-cert failed: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	a.trustMu.Lock()
	a.trustChecked = time.Time{}
	a.trustMu.Unlock()
	return nil
}

func stripPort(hostport string) string {
	if h, _, err := net.SplitHostPort(hostport); err == nil {
		return h
	}
	return strings.Trim(hostport, "[]")
}

func randomSerial() (*big.Int, error) {
	limit := new(big.Int).Lsh(big.NewInt(1), 128)
	return rand.Int(rand.Reader, limit)
}

func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	f, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".*.tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Chmod(perm); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, path)
}
