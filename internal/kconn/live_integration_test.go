//go:build integration

package kconn

// Against the M1 lab's SASL_SSL listener (bash lab/aio/up.sh):  make it-aio
//
// The lab's user "understudy" logs in with PLAIN or SCRAM-SHA-512 over TLS signed by the
// lab's CA. Every other way in must fail with the error that names why.

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/8BitTacoSupreme/understudy/internal/config"
)

const labClusterID = "MkU3OEVBNTcwNTJENDM2Qk"

// liveSASL is the lab's SASL_SSL bootstrap and CA file. The password is read by Opts from
// UNDERSTUDY_IT_SASL_PASSWORD, like a run reads sasl.passwordEnv.
func liveSASL(t *testing.T) (boot, ca string) {
	t.Helper()
	for _, v := range []string{"UNDERSTUDY_IT_SASL_BOOTSTRAP", "UNDERSTUDY_IT_SASL_CA", "UNDERSTUDY_IT_SASL_PASSWORD"} {
		if os.Getenv(v) == "" {
			t.Fatalf("%s is not set (integration tests never skip; see make it-aio)", v)
		}
	}
	return os.Getenv("UNDERSTUDY_IT_SASL_BOOTSTRAP"), os.Getenv("UNDERSTUDY_IT_SASL_CA")
}

func TestLiveSASLSSL(t *testing.T) {
	boot, ca := liveSASL(t)
	user := func(mech string) *config.SASL {
		return &config.SASL{Mechanism: mech, Username: "understudy", PasswordEnv: "UNDERSTUDY_IT_SASL_PASSWORD"}
	}
	labCA := &config.TLS{CAFile: ca}
	wrongPassword := func(string) string { return "not-the-lab-password" }
	cases := []struct {
		name   string
		sec    config.Security
		getenv func(string) string
		want   string // "" means the login succeeds
	}{
		{"SCRAM-SHA-512", config.Security{Protocol: "SASL_SSL", SASL: user("SCRAM-SHA-512"), TLS: labCA}, os.Getenv, ""},
		{"PLAIN", config.Security{Protocol: "SASL_SSL", SASL: user("PLAIN"), TLS: labCA}, os.Getenv, ""},
		{"wrong password", config.Security{Protocol: "SASL_SSL", SASL: user("SCRAM-SHA-512"), TLS: labCA}, wrongPassword,
			"SASL_AUTHENTICATION_FAILED"},
		{"SCRAM-SHA-256, which the user has no credential for", config.Security{Protocol: "SASL_SSL", SASL: user("SCRAM-SHA-256"), TLS: labCA}, os.Getenv,
			"SASL_AUTHENTICATION_FAILED"},
		{"a CA that didn't sign the broker", config.Security{Protocol: "SASL_SSL", SASL: user("SCRAM-SHA-512"),
			TLS: &config.TLS{CAFile: writePKI(t, t.TempDir()).ca}}, os.Getenv, "x509: certificate signed by unknown authority"},
		{"the system's CAs", config.Security{Protocol: "SASL_SSL", SASL: user("SCRAM-SHA-512")}, os.Getenv,
			"x509: certificate signed by unknown authority"},
		{"PLAINTEXT against the SASL_SSL port", config.Security{Protocol: "PLAINTEXT"}, os.Getenv,
			"is this a plaintext connection speaking to a tls endpoint?"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			opts, err := Opts(&config.Cluster{Brokers: []string{boot}, Security: c.sec}, c.getenv)
			if err != nil {
				t.Fatal(err)
			}
			kc, err := kgo.NewClient(opts...)
			if err != nil {
				t.Fatal(err)
			}
			defer kc.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			start := time.Now()
			md, err := kadm.NewClient(kc).BrokerMetadata(ctx)
			t.Logf("%v after %v", err, time.Since(start).Round(time.Millisecond))
			if c.want == "" {
				if err != nil || md.Cluster != labClusterID {
					t.Fatalf("metadata: cluster %q, error %v; want the lab cluster %s", md.Cluster, err, labClusterID)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("error = %v, want it to contain %q", err, c.want)
			}
			if pw := os.Getenv("UNDERSTUDY_IT_SASL_PASSWORD"); strings.Contains(err.Error(), pw) {
				t.Errorf("the error carries the password")
			}
		})
	}
}
