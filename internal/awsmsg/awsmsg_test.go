package awsmsg

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/Ali127Dev/xoutbox"
	"github.com/aws/smithy-go"
)

func TestBody(t *testing.T) {
	cases := []struct {
		in       []byte
		body     string
		encoding string
	}{
		{[]byte(`{"a":1}`), `{"a":1}`, ""},
		{[]byte("héllo\n\ttab"), "héllo\n\ttab", ""},
		{nil, " ", "empty"},
		{[]byte{0x00, 0x01, 0xff}, base64.StdEncoding.EncodeToString([]byte{0x00, 0x01, 0xff}), "base64"},
		{[]byte("bell\x07"), base64.StdEncoding.EncodeToString([]byte("bell\x07")), "base64"},
	}
	for _, c := range cases {
		body, enc := Body(c.in)
		if body != c.body || enc != c.encoding {
			t.Errorf("Body(%q) = %q, %q", c.in, body, enc)
		}
	}
}

func TestAttributes(t *testing.T) {
	e := xoutbox.NewEvent("t", "x", nil).WithKey("k").WithHeader("trace", "a")
	a, err := Attributes(e, "")
	if err != nil || len(a) != 4 || a["trace"] != "a" || a[xoutbox.HeaderID] != e.ID {
		t.Fatalf("simple: %v %v", a, err)
	}

	many := xoutbox.NewEvent("t", "x", nil)
	for i := range 12 {
		many = many.WithHeader(fmt.Sprint("h", i), "v")
	}
	for _, ev := range []xoutbox.Event{many, e.WithHeader("AWS.reserved", "x"), e.WithHeader("empty", ""), e.WithHeader("bad name", "x")} {
		a, err := Attributes(ev, "base64")
		if err != nil || len(a) != 2 || a[AttrEncoding] != "base64" {
			t.Fatalf("packed: %v %v", a, err)
		}
		var h map[string]string
		if err := json.Unmarshal([]byte(a[AttrHeaders]), &h); err != nil || h[xoutbox.HeaderID] != ev.ID {
			t.Fatalf("packed headers %q: %v", a[AttrHeaders], err)
		}
	}
	// Exactly at the limit with an encoding attribute: 9 headers + encoding fit.
	nine := xoutbox.NewEvent("t", "", nil)
	for i := range 8 {
		nine = nine.WithHeader(fmt.Sprint("h", i), "v")
	}
	if a, _ := Attributes(nine, "empty"); len(a) != 10 || a[AttrHeaders] != "" {
		t.Fatalf("at limit: %v", a)
	}
}

func TestClassify(t *testing.T) {
	perm := &smithy.GenericAPIError{Code: "InvalidParameterValue", Message: "x"}
	if !xoutbox.IsPermanent(Classify(fmt.Errorf("wrap: %w", perm))) {
		t.Fatal("InvalidParameterValue must be permanent")
	}
	if xoutbox.IsPermanent(Classify(&smithy.GenericAPIError{Code: "ThrottlingException"})) || xoutbox.IsPermanent(Classify(errors.New("net"))) {
		t.Fatal("throttling and network errors must be retryable")
	}
	if Classify(nil) != nil {
		t.Fatal("nil")
	}
}
