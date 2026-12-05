package kconn

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"

	"github.com/8BitTacoSupreme/understudy/internal/config"
)

// sentinel is the test password. No error may carry it.
const sentinel = "s3cret-sentinel-7f2a"

func getenv(k string) string {
	if k == "BENCH_PASSWORD" {
		return sentinel
	}
	return ""
}

// pki writes a CA and a leaf certificate it signed (for localhost) to dir, as PEM.
type pki struct {
	ca, cert, key string
	leaf          *x509.Certificate
}

func writePKI(t *testing.T, dir string) pki {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "understudy test CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leafTmpl := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "localhost"},
		DNSNames: []string{"localhost"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(leafDER)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	write := func(name, typ string, der []byte) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der}), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	return pki{ca: write("ca.pem", "CERTIFICATE", caDER), cert: write("client.pem", "CERTIFICATE", leafDER),
		key: write("client-key.pem", "PRIVATE KEY", keyDER), leaf: leaf}
}

// Every protocol, every built mechanism: the options carry the seed brokers, exactly the
// SASL mechanism named, the password from passwordEnv, and TLS only where the protocol
// has it, trusting the CA file when one is named.
func TestOpts(t *testing.T) {
	p := writePKI(t, t.TempDir())
	saslBlock := func(m string) *config.SASL {
		return &config.SASL{Mechanism: m, Username: "bench", PasswordEnv: "BENCH_PASSWORD"}
	}
	cases := []struct {
		name string
		sec  config.Security
		mech string // the SASL mechanism wanted; "" for none
		tls  bool
		ca   bool // trusts the CA file, not the system's CAs
		cert bool // presents a client certificate (mTLS)
	}{
		{"PLAINTEXT", config.Security{Protocol: "PLAINTEXT"}, "", false, false, false},
		{"SSL with the system's CAs", config.Security{Protocol: "SSL"}, "", true, false, false},
		{"SSL with a CA file", config.Security{Protocol: "SSL", TLS: &config.TLS{CAFile: p.ca}}, "", true, true, false},
		{"mTLS", config.Security{Protocol: "SSL", TLS: &config.TLS{CAFile: p.ca, CertFile: p.cert, KeyFile: p.key}}, "", true, true, true},
		{"SASL_PLAINTEXT PLAIN", config.Security{Protocol: "SASL_PLAINTEXT", SASL: saslBlock("PLAIN")}, "PLAIN", false, false, false},
		{"SASL_PLAINTEXT SCRAM-SHA-256", config.Security{Protocol: "SASL_PLAINTEXT", SASL: saslBlock("SCRAM-SHA-256")}, "SCRAM-SHA-256", false, false, false},
		{"SASL_SSL PLAIN with the system's CAs", config.Security{Protocol: "SASL_SSL", SASL: saslBlock("PLAIN")}, "PLAIN", true, false, false},
		{"SASL_SSL SCRAM-SHA-256", config.Security{Protocol: "SASL_SSL", SASL: saslBlock("SCRAM-SHA-256"), TLS: &config.TLS{CAFile: p.ca}}, "SCRAM-SHA-256", true, true, false},
		{"SASL_SSL SCRAM-SHA-512", config.Security{Protocol: "SASL_SSL", SASL: saslBlock("SCRAM-SHA-512"), TLS: &config.TLS{CAFile: p.ca}}, "SCRAM-SHA-512", true, true, false},
		{"SASL_SSL SCRAM-SHA-512 and mTLS", config.Security{Protocol: "SASL_SSL", SASL: saslBlock("SCRAM-SHA-512"),
			TLS: &config.TLS{CAFile: p.ca, CertFile: p.cert, KeyFile: p.key}}, "SCRAM-SHA-512", true, true, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			brokers := []string{"b1.example.internal:9093", "b2.example.internal:9093"}
			opts, err := Opts(&config.Cluster{Brokers: brokers, Security: c.sec}, getenv)
			if err != nil {
				t.Fatal(err)
			}
			// NewClient doesn't dial: it only applies the options, which OptValue reads back.
			kc, err := kgo.NewClient(opts...)
			if err != nil {
				t.Fatal(err)
			}
			defer kc.Close()
			if got := kc.OptValue(kgo.SeedBrokers).([]string); !slices.Equal(got, brokers) {
				t.Errorf("seed brokers = %v, want %v", got, brokers)
			}

			ms := kc.OptValue(kgo.SASL).([]sasl.Mechanism)
			switch {
			case c.mech == "" && len(ms) != 0:
				t.Errorf("SASL mechanisms = %d, want none", len(ms))
			case c.mech != "" && len(ms) != 1:
				t.Errorf("SASL mechanisms = %d, want exactly %s", len(ms), c.mech)
			case c.mech != "":
				if ms[0].Name() != c.mech {
					t.Errorf("SASL mechanism = %s, want %s", ms[0].Name(), c.mech)
				}
				// The first client message: PLAIN sends authzid NUL user NUL password, SCRAM
				// sends the user (n=bench) and a nonce.
				_, first, err := ms[0].Authenticate(context.Background(), brokers[0])
				if err != nil {
					t.Fatal(err)
				}
				want := "n=bench,"
				if c.mech == "PLAIN" {
					want = "\x00bench\x00" + sentinel
				}
				if !strings.Contains(string(first), want) {
					t.Errorf("first SASL message = %q, want it to contain %q", first, want)
				}
			}

			tc, _ := kc.OptValue(kgo.DialTLSConfig).(*tls.Config)
			if (tc != nil) != c.tls {
				t.Fatalf("TLS = %v, want %v", tc != nil, c.tls)
			}
			if tc == nil {
				return
			}
			if (tc.RootCAs != nil) != c.ca {
				t.Errorf("own CA pool = %v, want %v (none means the system's CAs)", tc.RootCAs != nil, c.ca)
			}
			if c.ca {
				if _, err := p.leaf.Verify(x509.VerifyOptions{Roots: tc.RootCAs, DNSName: "localhost"}); err != nil {
					t.Errorf("the CA file's pool doesn't verify a certificate that CA signed: %v", err)
				}
			}
			if (len(tc.Certificates) == 1) != c.cert {
				t.Errorf("client certificates = %d, want mTLS %v", len(tc.Certificates), c.cert)
			}
		})
	}
}

// Each way a cluster's security can't be set up fails before any client exists, says
// which field, and never carries the password.
func TestOptsErrors(t *testing.T) {
	dir := t.TempDir()
	p := writePKI(t, dir)
	notPEM := filepath.Join(dir, "not.pem")
	if err := os.WriteFile(notPEM, []byte("not a certificate\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	scram := &config.SASL{Mechanism: "SCRAM-SHA-512", Username: "bench", PasswordEnv: "BENCH_PASSWORD"}
	cases := []struct {
		name string
		sec  config.Security
		want string
	}{
		{"password variable unset", config.Security{Protocol: "SASL_SSL",
			SASL: &config.SASL{Mechanism: "PLAIN", Username: "bench", PasswordEnv: "NOT_SET_ANYWHERE"}},
			"security.sasl.passwordEnv: NOT_SET_ANYWHERE is not set"},
		{"CA file missing", config.Security{Protocol: "SASL_SSL", SASL: scram, TLS: &config.TLS{CAFile: filepath.Join(dir, "missing.pem")}},
			"security.tls.caFile: open " + filepath.Join(dir, "missing.pem")},
		{"CA file not PEM", config.Security{Protocol: "SASL_SSL", SASL: scram, TLS: &config.TLS{CAFile: notPEM}},
			"security.tls.caFile: " + notPEM + " holds no PEM certificate"},
		{"key file missing", config.Security{Protocol: "SSL", TLS: &config.TLS{CertFile: p.cert, KeyFile: filepath.Join(dir, "missing-key.pem")}},
			"security.tls.certFile, keyFile: open " + filepath.Join(dir, "missing-key.pem")},
		{"key doesn't match", config.Security{Protocol: "SASL_SSL", SASL: scram, TLS: &config.TLS{CertFile: p.cert, KeyFile: p.ca}},
			"security.tls.certFile, keyFile:"},
		{"OAUTHBEARER", config.Security{Protocol: "SASL_SSL", SASL: &config.SASL{Mechanism: "OAUTHBEARER", PasswordEnv: "BENCH_PASSWORD"}},
			"security.sasl.mechanism: OAUTHBEARER is not built yet"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			opts, err := Opts(&config.Cluster{Brokers: []string{"b1:9093"}, Security: c.sec}, getenv)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("error = %v\nwant it to contain %q", err, c.want)
			}
			if opts != nil {
				t.Errorf("options returned with an error: %d", len(opts))
			}
			if strings.Contains(err.Error(), sentinel) {
				t.Errorf("the error carries the password: %v", err)
			}
		})
	}
}

// A relative TLS path is read from the config file's directory, wherever the run starts.
func TestOptsReadsRelativePathsFromTheConfigDir(t *testing.T) {
	dir := t.TempDir()
	writePKI(t, dir)
	body := `version: 1
name: rel
source:
  mode: observe
  topics: [{name: t}]
clusters:
  c:
    bootstrap: b1:9093
    security:
      protocol: SSL
      tls: {caFile: ca.pem}
target:
  cluster: c
  allowClusterIds: [id]
`
	path := filepath.Join(dir, "understudy.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Chdir(t.TempDir()) // ca.pem is not in the working directory
	opts, err := Opts(cfg.TargetCluster(), getenv)
	if err != nil {
		t.Fatalf("relative caFile not found next to the config: %v", err)
	}
	kc, err := kgo.NewClient(opts...)
	if err != nil {
		t.Fatal(err)
	}
	defer kc.Close()
	if tc, _ := kc.OptValue(kgo.DialTLSConfig).(*tls.Config); tc == nil || tc.RootCAs == nil {
		t.Errorf("TLS config = %+v, want the CA file's pool", tc)
	}
}
