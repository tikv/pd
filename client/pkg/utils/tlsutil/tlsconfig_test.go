// Copyright 2026 TiKV Project Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package tlsutil

import (
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestAllowedCNWithSessionResumption(t *testing.T) {
	defer goleak.VerifyNone(t)
	re := require.New(t)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS12, MaxVersion: tls.VersionTLS12}
	server.StartTLS()
	defer server.Close()

	certFile := filepath.Join(t.TempDir(), "cert")
	re.NoError(os.WriteFile(certFile, nil, 0o600))
	info := tlsInfo{
		certFile:   certFile,
		keyFile:    certFile,
		allowedCNs: []string{server.Certificate().Subject.CommonName},
		parseFunc: func([]byte, []byte) (tls.Certificate, error) {
			return tls.Certificate{}, nil
		},
	}
	config, err := info.clientConfig()
	re.NoError(err)
	config.RootCAs = x509.NewCertPool()
	config.RootCAs.AddCert(server.Certificate())
	config.MaxVersion = tls.VersionTLS12
	config.ClientSessionCache = tls.NewLRUClientSessionCache(1)

	var resumed atomic.Bool
	if verify := config.VerifyConnection; verify != nil {
		config.VerifyConnection = func(state tls.ConnectionState) error {
			resumed.Store(state.DidResume)
			return verify(state)
		}
	}
	transport := &http.Transport{TLSClientConfig: config, DisableKeepAlives: true}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport}

	for _, wantResumed := range []bool{false, true} {
		resp, err := client.Get(server.URL)
		re.NoError(err)
		re.NoError(resp.Body.Close())
		re.Equal(http.StatusNoContent, resp.StatusCode)
		re.Equal(wantResumed, resp.TLS.DidResume)
	}

	// A cached session must still enforce the current CommonName allowlist.
	info.allowedCNs[0] = "disallowed"
	resumed.Store(false)
	resp, err := client.Get(server.URL)
	if resp != nil {
		defer resp.Body.Close()
	}
	re.ErrorContains(err, "CommonName authentication failed")
	re.True(resumed.Load())
}
