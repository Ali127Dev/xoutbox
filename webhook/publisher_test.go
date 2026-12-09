package webhook_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Ali127Dev/xoutbox"
	"github.com/Ali127Dev/xoutbox/memstore"
	"github.com/Ali127Dev/xoutbox/webhook"
)

// From the Standard Webhooks test vectors.
const secret = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw" //nolint:gosec // public Standard Webhooks test vector

func TestSignedDeliveryVerifies(t *testing.T) {
	var got atomic.Pointer[http.Request]
	var body atomic.Pointer[[]byte]
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		got.Store(r)
		body.Store(&b)
		if err := webhook.Verify(secret, r.Header, b, 5*time.Minute); err != nil {
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	p, err := webhook.New(webhook.Config{URL: srv.URL, Secret: secret, Header: http.Header{"Authorization": {"Bearer t"}}})
	if err != nil {
		t.Fatal(err)
	}
	e, _ := xoutbox.NewJSONEvent("orders", "order.created", map[string]int{"id": 1})
	e = e.WithKey("cust-1").WithHeader("bad\nname", "x").WithHeader("trace", "a\r\nInjected: 1")
	if err := p.Publish(context.Background(), e); err != nil {
		t.Fatal(err)
	}
	r := got.Load()
	if r.Header.Get(webhook.HeaderWebhookID) != e.ID || r.Header.Get("Content-Type") != "application/json" ||
		r.Header.Get("Authorization") != "Bearer t" || r.Header.Get(xoutbox.HeaderType) != "order.created" ||
		r.Header.Get(xoutbox.HeaderKey) != "cust-1" || r.Header.Get("Injected") != "" || r.Header.Get("trace") != "aInjected: 1" {
		t.Fatalf("headers %v", r.Header)
	}
	if string(*body.Load()) != `{"id":1}` {
		t.Fatalf("body %s", *body.Load())
	}
}

func TestVerifyRejectsTampering(t *testing.T) {
	h := http.Header{}
	h.Set(webhook.HeaderWebhookID, "msg_p5jXN8AQM9LWM0D4loKWxJek")
	h.Set(webhook.HeaderWebhookTimestamp, "1614265330")
	h.Set(webhook.HeaderWebhookSignature, "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=")
	body := []byte(`{"test": 2432232314}`)

	// The official test vector verifies (with an unlimited tolerance, since it is from 2021).
	if err := webhook.Verify(secret, h, body, 100*365*24*time.Hour); err != nil {
		t.Fatalf("official vector: %v", err)
	}
	if err := webhook.Verify(secret, h, []byte(`{"test": 1}`), 100*365*24*time.Hour); !errors.Is(err, webhook.ErrInvalidSignature) {
		t.Fatalf("tampered body: %v", err)
	}
	if err := webhook.Verify(secret, h, body, 5*time.Minute); !errors.Is(err, webhook.ErrInvalidTimestamp) {
		t.Fatalf("stale timestamp: %v", err)
	}
	if err := webhook.Verify(secret, http.Header{}, body, time.Minute); !errors.Is(err, webhook.ErrMissingHeaders) {
		t.Fatalf("missing headers: %v", err)
	}
}

func TestStatusClassification(t *testing.T) {
	cases := map[int]string{200: "ok", 204: "ok", 400: "permanent", 410: "permanent", 413: "permanent", 422: "permanent",
		401: "retry", 403: "retry", 404: "retry", 408: "retry", 425: "retry", 429: "retry", 500: "retry", 503: "retry",
		301: "retry", 302: "retry", 307: "retry"}
	for code, want := range cases {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(code)
			_, _ = w.Write([]byte("reason"))
		}))
		p, _ := webhook.New(webhook.Config{URL: srv.URL})
		err := p.Publish(context.Background(), xoutbox.NewEvent("t", "x", nil))
		srv.Close()
		var got string
		switch {
		case err == nil:
			got = "ok"
		case xoutbox.IsPermanent(err):
			got = "permanent"
		default:
			got = "retry"
		}
		var se *webhook.StatusError
		if got != want || (err != nil && (!errors.As(err, &se) || se.StatusCode != code || se.Body != "reason")) {
			t.Errorf("HTTP %d: got %s (%v), want %s", code, got, err, want)
		}
	}
}

func TestEndpointAndNetworkErrors(t *testing.T) {
	p, _ := webhook.New(webhook.Config{Endpoint: func(e xoutbox.Event) (string, error) {
		if e.Topic == "" {
			return "", xoutbox.ErrNoTopic
		}
		return "http://127.0.0.1:1/" + e.Topic, nil
	}})
	if err := p.Publish(context.Background(), xoutbox.NewEvent("", "x", nil)); !errors.Is(err, xoutbox.ErrNoTopic) {
		t.Fatalf("endpoint error: %v", err)
	}
	if err := p.Publish(context.Background(), xoutbox.NewEvent("t", "x", nil)); err == nil || xoutbox.IsPermanent(err) {
		t.Fatalf("connection refused must be retryable: %v", err)
	}
}

func TestNewValidates(t *testing.T) {
	for _, cfg := range []webhook.Config{
		{},
		{URL: "ftp://x"},
		{URL: "http://x", Secret: "short"},
		{URL: "http://x", Secret: "whsec_!!!"},
	} {
		if _, err := webhook.New(cfg); err == nil {
			t.Errorf("config %+v accepted", cfg)
		}
	}
}

func TestEndToEndWithWorker(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable) // first attempt fails, then succeeds
			return
		}
		if !strings.HasPrefix(r.URL.Path, "/hooks") {
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	p, _ := webhook.New(webhook.Config{URL: srv.URL + "/hooks", Secret: secret})
	s := memstore.New()
	if err := s.Insert(context.Background(), xoutbox.NewEvent("t", "x", []byte("{}"))); err != nil {
		t.Fatal(err)
	}
	w := xoutbox.NewWorker(s, p, xoutbox.WithBackoff(xoutbox.ConstantBackoff(0)))
	for range 3 {
		if _, err := w.RunOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if n := len(s.Records(xoutbox.StatusPublished)); n != 1 || hits.Load() != 2 {
		t.Fatalf("published=%d hits=%d", n, hits.Load())
	}
}

func TestRedirectIsNotFollowed(t *testing.T) {
	var methods []string
	mux := http.NewServeMux()
	mux.HandleFunc("/old", func(w http.ResponseWriter, r *http.Request) {
		methods = append(methods, r.Method)
		http.Redirect(w, r, "/new", http.StatusFound)
	})
	mux.HandleFunc("/new", func(_ http.ResponseWriter, r *http.Request) { methods = append(methods, r.Method) })
	srv := httptest.NewServer(mux)
	defer srv.Close()

	client := &http.Client{}
	p, _ := webhook.New(webhook.Config{URL: srv.URL + "/old", Client: client})
	err := p.Publish(context.Background(), xoutbox.NewEvent("t", "x", []byte("body")))
	var se *webhook.StatusError
	if !errors.As(err, &se) || se.StatusCode != http.StatusFound || len(methods) != 1 {
		t.Fatalf("err=%v methods=%v: a redirect must fail the delivery, not succeed with a GET", err, methods)
	}
	if client.CheckRedirect != nil {
		t.Fatal("the caller's client must not be modified")
	}
}

func TestConfiguredHeadersWin(t *testing.T) {
	var auth atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { auth.Store(r.Header.Get("Authorization")) }))
	defer srv.Close()
	p, _ := webhook.New(webhook.Config{URL: srv.URL, Header: http.Header{"Authorization": {"Bearer real"}}})
	if err := p.Publish(context.Background(), xoutbox.NewEvent("t", "x", nil).WithHeader("authorization", "Bearer spoofed")); err != nil {
		t.Fatal(err)
	}
	if auth.Load() != "Bearer real" {
		t.Fatalf("Authorization = %v", auth.Load())
	}
}
