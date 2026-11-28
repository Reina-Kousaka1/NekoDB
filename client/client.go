// Package client is the official Go client for the NekoDB protocol v1.
package client

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"os"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/protocol/v1"
)

type Config struct {
	Address    string
	ServerName string
	CAFile     string
	ClientCert string
	ClientKey  string
	Timeout    time.Duration
}

type Client struct {
	address string
	timeout time.Duration
	tls     *tls.Config
}

func New(cfg Config) (*Client, error) {
	if cfg.Address == "" || cfg.ServerName == "" || cfg.CAFile == "" || cfg.ClientCert == "" ||
		cfg.ClientKey == "" || cfg.Timeout <= 0 || cfg.Timeout > 2*time.Minute {
		return nil, errors.New("invalid NekoDB client configuration")
	}
	caPEM, err := os.ReadFile(cfg.CAFile)
	if err != nil {
		return nil, errors.New("unable to load NekoDB server CA")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("NekoDB server CA contains no valid certificates")
	}
	certificate, err := tls.LoadX509KeyPair(cfg.ClientCert, cfg.ClientKey)
	if err != nil {
		return nil, errors.New("unable to load NekoDB client certificate")
	}
	return &Client{address: cfg.Address, timeout: cfg.Timeout, tls: &tls.Config{
		MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS13,
		ServerName: cfg.ServerName, RootCAs: roots, Certificates: []tls.Certificate{certificate},
		NextProtos: []string{"nekodb/1"},
	}}, nil
}

// Do exchanges one request over one authenticated TLS connection. The client
// does not retry automatically; callers must decide how to resolve unknown
// mutation outcomes using the same idempotency key.
func (c *Client) Do(ctx context.Context, request v1.Request) (v1.Response, error) {
	if c == nil || c.tls == nil || ctx == nil || v1.ValidateRequest(request) != nil {
		return v1.Response{}, v1.ErrInvalidFrame
	}
	dialCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	dialer := &tls.Dialer{NetDialer: &net.Dialer{}, Config: c.tls.Clone()}
	conn, err := dialer.DialContext(dialCtx, "tcp", c.address)
	if err != nil {
		return v1.Response{}, err
	}
	defer conn.Close()
	stopClose := context.AfterFunc(dialCtx, func() { _ = conn.Close() })
	defer stopClose()
	deadline := time.Now().Add(c.timeout)
	if ctxDeadline, ok := dialCtx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	if err := conn.SetDeadline(deadline); err != nil {
		return v1.Response{}, err
	}
	if err := v1.WriteRequest(conn, request); err != nil {
		return v1.Response{}, err
	}
	response, err := v1.ReadResponse(conn)
	if err != nil {
		return v1.Response{}, err
	}
	if response.RequestID != request.RequestID || response.Version != request.Version {
		return v1.Response{}, v1.ErrInvalidFrame
	}
	return response, nil
}
