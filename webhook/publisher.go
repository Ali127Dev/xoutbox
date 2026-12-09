// Package webhook delivers outbox events as HTTP requests — signed webhooks to
// customers or partners, or calls into internal services that have no broker.
//
// Requests follow the Standard Webhooks specification
// (https://www.standardwebhooks.com): every request carries webhook-id (the
// event ID, stable across retries so receivers can de-duplicate),
// webhook-timestamp and, when a secret is configured, webhook-signature —
// "v1,<base64 HMAC-SHA256 of id.timestamp.body>". Receivers written in Go can
// check it with Verify; the official Standard Webhooks libraries for other
// languages verify it as well.
//
// Response handling: 2xx is success. Statuses that mean "this request can never
// succeed" dead-letter the event at once: 400, 405, 410, 413, 414, 415, 422 and
// 501. Everything else — 5xx, 408, 429, but also 401/403/404 and 3xx, which
// usually mean a receiver mid-deploy or a credential being rotated — is retried
// with the worker's backoff until the event's attempt limit. Network errors are
// retried. Redirects are never followed: following one would turn the POST into
// a body-less GET and report success for a request the receiver never got.
package webhook

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Ali127Dev/xoutbox"
)

// Standard Webhooks header names.
const (
	HeaderWebhookID        = "webhook-id"
	HeaderWebhookTimestamp = "webhook-timestamp"
	HeaderWebhookSignature = "webhook-signature"
)

// Config configures the publisher.
type Config struct {
	// URL receives every event, unless Endpoint is set.
	URL string
	// Endpoint, if set, picks the destination URL per event (e.g. from
	// e.Topic). Return an error wrapped with xoutbox.Permanent for events
	// that can never be delivered.
	Endpoint func(e xoutbox.Event) (string, error)
	// Secret enables request signing. Either a Standard Webhooks secret
	// ("whsec_" + base64) or any raw string of at least 16 bytes.
	Secret string
	// Method defaults to POST.
	Method string
	// Header is added to every request (e.g. an Authorization header).
	Header http.Header
	// Client defaults to a client with sane transport timeouts; the per-call
	// deadline always comes from the worker's publish timeout. A copy is used,
	// with redirect following disabled.
	Client *http.Client
	// UserAgent defaults to "xoutbox-webhook".
	UserAgent string
}

// Publisher implements xoutbox.Publisher. Safe for concurrent use.
type Publisher struct {
	cfg    Config
	key    []byte
	client *http.Client
	now    func() time.Time
}

var _ xoutbox.Publisher = (*Publisher)(nil)

// StatusError is returned for a non-2xx response.
type StatusError struct {
	StatusCode int
	Body       string // first bytes of the response body, for the dead-letter record
}

func (e *StatusError) Error() string {
	if e.Body == "" {
		return fmt.Sprintf("webhook: HTTP %d", e.StatusCode)
	}
	return fmt.Sprintf("webhook: HTTP %d: %s", e.StatusCode, e.Body)
}

// New validates cfg and creates a publisher.
func New(cfg Config) (*Publisher, error) {
	if cfg.URL == "" && cfg.Endpoint == nil {
		return nil, errors.New("webhook: URL or Endpoint is required")
	}
	if cfg.URL != "" && !strings.HasPrefix(cfg.URL, "http://") && !strings.HasPrefix(cfg.URL, "https://") {
		return nil, fmt.Errorf("webhook: URL %q must be http(s)", cfg.URL)
	}
	if cfg.Method == "" {
		cfg.Method = http.MethodPost
	}
	if cfg.UserAgent == "" {
		cfg.UserAgent = "xoutbox-webhook"
	}
	p := &Publisher{cfg: cfg, client: cfg.Client, now: time.Now}
	if cfg.Secret != "" {
		key, err := decodeSecret(cfg.Secret)
		if err != nil {
			return nil, err
		}
		p.key = key
	}
	if p.client == nil {
		p.client = &http.Client{Transport: &http.Transport{
			Proxy:                 http.ProxyFromEnvironment,
			MaxIdleConnsPerHost:   32,
			IdleConnTimeout:       90 * time.Second,
			TLSHandshakeTimeout:   10 * time.Second,
			ResponseHeaderTimeout: 30 * time.Second,
			ForceAttemptHTTP2:     true,
		}}
	} else {
		c := *cfg.Client // never mutate the caller's client
		p.client = &c
	}
	p.client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return p, nil
}

func decodeSecret(s string) ([]byte, error) {
	if rest, ok := strings.CutPrefix(s, "whsec_"); ok {
		key, err := base64.StdEncoding.DecodeString(rest)
		if err != nil {
			return nil, fmt.Errorf("webhook: invalid whsec_ secret: %w", err)
		}
		if len(key) < 16 {
			return nil, errors.New("webhook: secret must be at least 16 bytes")
		}
		return key, nil
	}
	if len(s) < 16 {
		return nil, errors.New("webhook: secret must be at least 16 bytes")
	}
	return []byte(s), nil
}

// Publish sends one request and classifies the response.
func (p *Publisher) Publish(ctx context.Context, e xoutbox.Event) error {
	url := p.cfg.URL
	if p.cfg.Endpoint != nil {
		var err error
		if url, err = p.cfg.Endpoint(e); err != nil {
			return err
		}
	}
	req, err := http.NewRequestWithContext(ctx, p.cfg.Method, url, bytes.NewReader(e.Payload))
	if err != nil {
		return xoutbox.Permanent(fmt.Errorf("webhook: build request: %w", err))
	}
	for k, v := range xoutbox.MessageHeaders(e) {
		if validHeaderName(k) {
			req.Header.Set(k, sanitizeHeaderValue(v))
		}
	}
	// Configured headers (e.g. Authorization) win over event headers.
	for k, vs := range p.cfg.Header {
		req.Header.Del(k)
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
	if req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", "application/octet-stream")
	}
	req.Header.Set("User-Agent", p.cfg.UserAgent)

	ts := strconv.FormatInt(p.now().Unix(), 10)
	req.Header.Set(HeaderWebhookID, e.ID)
	req.Header.Set(HeaderWebhookTimestamp, ts)
	if p.key != nil {
		req.Header.Set(HeaderWebhookSignature, "v1,"+sign(p.key, e.ID, ts, e.Payload))
	}

	resp, err := p.client.Do(req)
	if err != nil {
		return fmt.Errorf("webhook: %w", err)
	}
	defer resp.Body.Close()
	snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10)) // let the connection be reused

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	serr := &StatusError{StatusCode: resp.StatusCode, Body: strings.TrimSpace(string(snippet))}
	if permanentStatus(resp.StatusCode) {
		return xoutbox.Permanent(serr)
	}
	return serr
}

// permanentStatus reports statuses that no retry of the same request can fix.
func permanentStatus(code int) bool {
	switch code {
	case http.StatusBadRequest, http.StatusMethodNotAllowed, http.StatusGone,
		http.StatusRequestEntityTooLarge, http.StatusRequestURITooLong,
		http.StatusUnsupportedMediaType, http.StatusUnprocessableEntity, http.StatusNotImplemented:
		return true
	}
	return false
}

func sign(key []byte, id, ts string, body []byte) string {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(id))
	mac.Write([]byte{'.'})
	mac.Write([]byte(ts))
	mac.Write([]byte{'.'})
	mac.Write(body)
	return base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

// Errors returned by Verify.
var (
	ErrMissingHeaders   = errors.New("webhook: missing webhook-id, webhook-timestamp or webhook-signature header")
	ErrInvalidTimestamp = errors.New("webhook: timestamp outside the tolerance window")
	ErrInvalidSignature = errors.New("webhook: no matching signature")
)

// Verify checks a received webhook against secret (the same value given to
// Config.Secret), rejecting requests whose timestamp differs from now by more
// than tolerance (use ~5 minutes) to prevent replays. body must be the exact
// raw request body.
//
//	body, _ := io.ReadAll(r.Body)
//	if err := webhook.Verify(secret, r.Header, body, 5*time.Minute); err != nil {
//	    http.Error(w, "invalid signature", http.StatusUnauthorized)
//	    return
//	}
func Verify(secret string, h http.Header, body []byte, tolerance time.Duration) error {
	key, err := decodeSecret(secret)
	if err != nil {
		return err
	}
	id, ts, sigs := h.Get(HeaderWebhookID), h.Get(HeaderWebhookTimestamp), h.Get(HeaderWebhookSignature)
	if id == "" || ts == "" || sigs == "" {
		return ErrMissingHeaders
	}
	sec, err := strconv.ParseInt(ts, 10, 64)
	if err != nil {
		return ErrInvalidTimestamp
	}
	if d := time.Since(time.Unix(sec, 0)); d > tolerance || d < -tolerance {
		return ErrInvalidTimestamp
	}
	want := sign(key, id, ts, body)
	for sig := range strings.FieldsSeq(sigs) {
		if v, ok := strings.CutPrefix(sig, "v1,"); ok && hmac.Equal([]byte(v), []byte(want)) {
			return nil
		}
	}
	return ErrInvalidSignature
}

// validHeaderName reports whether k is an RFC 9110 token, so a malformed event
// header can never break the request.
func validHeaderName(k string) bool {
	if k == "" {
		return false
	}
	for i := 0; i < len(k); i++ {
		c := k[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' {
			continue
		}
		if !strings.ContainsRune("!#$%&'*+-.^_`|~", rune(c)) {
			return false
		}
	}
	return true
}

// sanitizeHeaderValue removes characters that are invalid in a header value
// (CR, LF, NUL), preventing header injection through event headers.
func sanitizeHeaderValue(v string) string {
	return strings.Map(func(r rune) rune {
		if r == '\r' || r == '\n' || r == 0 {
			return -1
		}
		return r
	}, v)
}
