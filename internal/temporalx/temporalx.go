// Package temporalx dials shipyard's Temporal frontend the way the
// platform's guide says a claim's worker must (holos-run/distro,
// docs/temporal.md): TLS trusting the private root, and an access token read
// again for every call, from a file the kubelet keeps current, or from a
// command for a person at a workstation.
package temporalx

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"os"
	"strings"

	"go.temporal.io/sdk/client"
	tlog "go.temporal.io/sdk/log"
)

// Options say where Temporal is and how to authenticate.
type Options struct {
	Address   string
	Namespace string
	// CAFile is the private root the address is served under.
	CAFile string
	// Token returns the current access token, for every call.
	Token  func(context.Context) (string, error)
	Logger tlog.Logger
}

// FileToken reads the token from path for every call: under the worker
// controller, /etc/temporal/tls-ca/token.
func FileToken(path string) func(context.Context) (string, error) {
	return func(context.Context) (string, error) {
		b, err := os.ReadFile(path)
		if err != nil {
			return "", err
		}
		return strings.TrimSpace(string(b)), nil
	}
}

// Dial connects to Temporal.
func Dial(o Options) (client.Client, error) {
	if o.Address == "" || o.Namespace == "" {
		return nil, fmt.Errorf("the Temporal address and namespace must be set")
	}
	co := client.Options{HostPort: o.Address, Namespace: o.Namespace, Logger: o.Logger}
	if o.Token != nil {
		co.Credentials = client.NewAPIKeyDynamicCredentials(o.Token)
	}
	if o.CAFile != "" {
		pem, err := os.ReadFile(o.CAFile)
		if err != nil {
			return nil, err
		}
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("%s holds no PEM certificates", o.CAFile)
		}
		host, _, err := net.SplitHostPort(o.Address)
		if err != nil {
			return nil, err
		}
		co.ConnectionOptions.TLS = &tls.Config{RootCAs: roots, ServerName: host, MinVersion: tls.VersionTLS12}
	}
	return client.Dial(co)
}
