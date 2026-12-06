// Package kconn turns a cluster's config into the options every Kafka client in
// Understudy connects with: the seed brokers, SASL and TLS. The preflight and admin
// clients, the observer, and the replay reader and producer all start from these, so they
// reach a cluster the same way.
package kconn

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"github.com/8BitTacoSupreme/understudy/internal/config"
)

// Opts returns the options that reach cl. getenv reads sasl.passwordEnv (os.Getenv in a
// run). The password goes into the SASL mechanism only: no error carries it, and nothing
// Understudy writes does.
//
// Load has checked that the protocol and its blocks agree. Opts reads the password and the
// TLS files, so a run fails at preflight, before any client exists, when one is missing.
func Opts(cl *config.Cluster, getenv func(string) string) ([]kgo.Opt, error) {
	opts := []kgo.Opt{kgo.SeedBrokers(cl.Brokers...)}
	sec := cl.Security
	if sec.Protocol == "SASL_PLAINTEXT" || sec.Protocol == "SASL_SSL" {
		m, err := mechanism(sec.SASL, getenv)
		if err != nil {
			return nil, err
		}
		opts = append(opts, kgo.SASL(m))
	}
	if sec.Protocol == "SSL" || sec.Protocol == "SASL_SSL" {
		c, err := tlsConfig(cl)
		if err != nil {
			return nil, err
		}
		opts = append(opts, kgo.DialTLSConfig(c))
	}
	return opts, nil
}

func mechanism(s *config.SASL, getenv func(string) string) (sasl.Mechanism, error) {
	pass := getenv(s.PasswordEnv)
	if pass == "" {
		return nil, fmt.Errorf("security.sasl.passwordEnv: %s is not set (it holds the %s password for %s)", s.PasswordEnv, s.Mechanism, s.Username)
	}
	switch s.Mechanism {
	case "PLAIN":
		return plain.Auth{User: s.Username, Pass: pass}.AsMechanism(), nil
	case "SCRAM-SHA-256":
		return scram.Auth{User: s.Username, Pass: pass}.AsSha256Mechanism(), nil
	case "SCRAM-SHA-512":
		return scram.Auth{User: s.Username, Pass: pass}.AsSha512Mechanism(), nil
	}
	return nil, fmt.Errorf("security.sasl.mechanism: %s is not built yet", s.Mechanism)
}

// tlsConfig trusts the CA file when one is named, else the system's CAs, and presents the
// client certificate when one is named (mTLS). franz-go sets ServerName per broker.
func tlsConfig(cl *config.Cluster) (*tls.Config, error) {
	c := &tls.Config{}
	t := cl.Security.TLS
	if t == nil {
		return c, nil
	}
	if t.CAFile != "" {
		path := cl.Path(t.CAFile)
		pem, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("security.tls.caFile: %w", err)
		}
		c.RootCAs = x509.NewCertPool()
		if !c.RootCAs.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("security.tls.caFile: %s holds no PEM certificate", path)
		}
	}
	if t.CertFile != "" {
		kp, err := tls.LoadX509KeyPair(cl.Path(t.CertFile), cl.Path(t.KeyFile))
		if err != nil {
			return nil, fmt.Errorf("security.tls.certFile, keyFile: %w", err)
		}
		c.Certificates = []tls.Certificate{kp}
	}
	return c, nil
}
