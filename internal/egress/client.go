package egress

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"time"

	"github.com/flexer2006/hopper/internal/deliver"
	"github.com/flexer2006/hopper/internal/domain"
)

type Client struct {
	lookup  lookupFunc
	dial    dialFunc
	roots   *x509.CertPool
	timeout time.Duration
	maxBody int64
}

type lookupFunc func(ctx context.Context, host string) ([]netip.Addr, error)

type dialFunc func(ctx context.Context, network, addr string) (net.Conn, error)

const (
	dialTimeout  = 5 * time.Second
	tlsTimeout   = 5 * time.Second
	totalTimeout = 10 * time.Second
	maxBody      = 1 << 20
	httpsPort    = "443"
	httpPort     = "80"
)

var (
	_ deliver.HTTP = (*Client)(nil)

	errDialMismatch = errors.New("dial address is not the pinned ip")
)

func NewWithLimits(timeout time.Duration, maxBody int64) *Client {
	client := new(Client{
		lookup:  nil,
		dial:    nil,
		roots:   nil,
		timeout: timeout,
		maxBody: maxBody,
	})

	return client
}

func (c *Client) Post(ctx context.Context, in deliver.HTTPRequest) (deliver.HTTPResult, error) {
	if in.JobID == "" || in.Cycle < 0 || in.Attempt < 1 {
		return deliver.HTTPResult{}, ErrInvalidRequest
	}

	parsed, err := domain.ParseTarget(in.Target)
	if err != nil {
		return deliver.HTTPResult{}, err
	}

	host := parsed.Hostname()
	port := parsed.Port()

	if port == "" {
		port = httpPort
		if parsed.Scheme == "https" {
			port = httpsPort
		}
	}

	ctx, cancel := context.WithTimeout(ctx, c.requestTimeout())
	defer cancel()

	pin, err := c.resolve(ctx, host, port)
	if err != nil {
		return deliver.HTTPResult{}, err
	}

	return c.roundTrip(ctx, pin, host, parsed, in)
}

func (c *Client) requestTimeout() time.Duration {
	if c != nil && c.timeout > 0 {
		return c.timeout
	}

	return totalTimeout
}

func (c *Client) bodyLimit() int64 {
	if c != nil && c.maxBody > 0 {
		return c.maxBody
	}

	return maxBody
}

func (c *Client) roundTrip(
	ctx context.Context,
	pin netip.AddrPort,
	serverName string,
	parsed *url.URL,
	in deliver.HTTPRequest,
) (deliver.HTTPResult, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, parsed.String(), bytes.NewReader(in.Payload))
	if err != nil {
		return deliver.HTTPResult{}, fmt.Errorf("egress request: %w", err)
	}

	pinStr := pin.String()
	req.URL.Host = pinStr
	req.Host = parsed.Host
	req.Header.Set("Idempotency-Key", domain.IdempotencyKey(in.JobID, in.Cycle, in.Attempt))
	req.Header.Set("Content-Type", "application/json")

	client := new(http.Client{
		Transport:     c.transport(pin, pinStr, serverName),
		CheckRedirect: rejectRedirect,
	})

	resp, err := client.Do(req)
	if err != nil {
		return deliver.HTTPResult{}, fmt.Errorf("egress transport: %w", scrubTransport(err))
	}

	limit := c.bodyLimit()
	n, readErr := io.Copy(io.Discard, io.LimitReader(resp.Body, limit+1))
	closeErr := resp.Body.Close()

	res := deliver.HTTPResult{
		StatusCode: resp.StatusCode,
		BytesRead:  int(min(n, limit)),
		Truncated:  n > limit,
	}

	switch {
	case readErr != nil:
		res.BodyErr = fmt.Errorf("egress read: %w", readErr)
	case closeErr != nil:
		res.BodyErr = fmt.Errorf("egress close: %w", closeErr)
	case res.Truncated:
		res.BodyErr = ErrBodyLimit
	}

	return res, nil
}

func (c *Client) transport(pin netip.AddrPort, pinStr, serverName string) *http.Transport {
	protos := new(http.Protocols)
	protos.SetHTTP1(true)

	cfg := new(tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: serverName,
		RootCAs:    c.roots,
	})

	return new(http.Transport{
		Proxy:                 noProxy,
		ForceAttemptHTTP2:     false,
		DisableKeepAlives:     true,
		TLSHandshakeTimeout:   tlsTimeout,
		TLSNextProto:          map[string]func(authority string, c *tls.Conn) http.RoundTripper{},
		Protocols:             protos,
		TLSClientConfig:       cfg,
		DialContext:           c.pinDial(pin, pinStr),
		ResponseHeaderTimeout: c.requestTimeout(),
	})
}

func (c *Client) pinDial(
	pin netip.AddrPort,
	want string,
) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		if network != "tcp" && network != "tcp4" && network != "tcp6" {
			return nil, errDialMismatch
		}

		if addr != want {
			return nil, errDialMismatch
		}

		return c.dialTCP(ctx, network, pin, want)
	}
}

func (c *Client) dialTCP(
	ctx context.Context,
	network string,
	pin netip.AddrPort,
	addr string,
) (net.Conn, error) {
	if c.dial != nil {
		return c.dial(ctx, network, addr)
	}

	var dialer net.Dialer
	dialer.Timeout = dialTimeout

	conn, err := dialer.DialTCP(ctx, network, netip.AddrPort{}, pin)
	if err != nil {
		return nil, fmt.Errorf("egress dial: %w", err)
	}

	return conn, nil
}

func (c *Client) resolve(ctx context.Context, host, port string) (netip.AddrPort, error) {
	ip, parseErr := netip.ParseAddr(host)
	if parseErr == nil {
		if denied(ip) {
			return netip.AddrPort{}, ErrBlocked
		}

		return parseAddrPort(ip, port)
	}

	addrs, err := c.lookupHost(ctx, host)
	if err != nil {
		return netip.AddrPort{}, err
	}

	if len(addrs) == 0 {
		return netip.AddrPort{}, ErrEmptyResolution
	}

	if slices.ContainsFunc(addrs, denied) {
		return netip.AddrPort{}, ErrBlocked
	}

	return parseAddrPort(addrs[0], port)
}

func (c *Client) lookupHost(ctx context.Context, host string) ([]netip.Addr, error) {
	var (
		addrs []netip.Addr
		err   error
	)

	if c.lookup != nil {
		addrs, err = c.lookup(ctx, host)
	} else {
		addrs, err = net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	}

	if err != nil {
		return nil, fmt.Errorf("egress lookup: %w", scrubLookup(err))
	}

	return addrs, nil
}

func rejectRedirect(_ *http.Request, _ []*http.Request) error {
	return http.ErrUseLastResponse
}

func noProxy(_ *http.Request) (*url.URL, error) {
	return nil, nil //nolint:nilnil // Transport.Proxy: nil URL disables HTTP_PROXY (never DefaultTransport)
}

func scrubTransport(err error) error {
	urlErr, ok := errors.AsType[*url.Error](err)
	if ok && urlErr.Err != nil {
		return urlErr.Err
	}

	return err
}

func scrubLookup(err error) error {
	dnsErr, ok := errors.AsType[*net.DNSError](err)
	if !ok {
		return err
	}

	clone := *dnsErr
	clone.Name = ""
	clone.Server = ""

	return &clone
}

func parseAddrPort(ip netip.Addr, port string) (netip.AddrPort, error) {
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil {
		return netip.AddrPort{}, fmt.Errorf("%w: %w", ErrInvalidRequest, err)
	}
	if n == 0 {
		return netip.AddrPort{}, fmt.Errorf("%w: %w", ErrInvalidRequest, strconv.ErrRange)
	}

	return netip.AddrPortFrom(ip.Unmap().WithZone(""), uint16(n)), nil
}
