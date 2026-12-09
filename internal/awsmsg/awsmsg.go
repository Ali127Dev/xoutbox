// Package awsmsg maps outbox events onto the message limits shared by Amazon
// SQS and SNS.
package awsmsg

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"

	"github.com/Ali127Dev/xoutbox"
	"github.com/aws/smithy-go"
)

// Attribute names set by the encoding fallbacks.
const (
	// AttrEncoding is "base64" when the body is the base64 of the payload
	// (binary payloads), or "empty" when the payload was empty (the body is
	// then a single space, since SQS and SNS reject empty bodies).
	AttrEncoding = "outbox-encoding"
	// AttrHeaders holds every header as a JSON object when they do not fit in
	// individual attributes (more than allowed, or invalid names/values).
	AttrHeaders = "outbox-headers"
)

// maxAttributes is the SQS/SNS limit on message attributes.
const maxAttributes = 10

// Body returns the message body for payload and the AttrEncoding value ("" for
// a plain text body).
func Body(payload []byte) (body, encoding string) {
	switch {
	case len(payload) == 0:
		return " ", "empty"
	case validText(payload):
		return string(payload), ""
	default:
		return base64.StdEncoding.EncodeToString(payload), "base64"
	}
}

// validText reports whether b only holds characters SQS and SNS accept:
// #x9 | #xA | #xD | #x20-#xD7FF | #xE000-#xFFFD | #x10000-#x10FFFF.
func validText(b []byte) bool {
	for len(b) > 0 {
		r, size := utf8.DecodeRune(b)
		if (r == utf8.RuneError && size <= 1) || !allowedRune(r) {
			return false
		}
		b = b[size:]
	}
	return true
}

func allowedRune(r rune) bool {
	switch {
	case r == 0x9, r == 0xA, r == 0xD:
		return true
	case r >= 0x20 && r <= 0xD7FF, r >= 0xE000 && r <= 0xFFFD, r >= 0x10000 && r <= 0x10FFFF:
		return true
	}
	return false
}

// Attributes returns the string attributes for e: one per message header, or —
// when they would break AWS limits — a single AttrHeaders JSON attribute.
// encoding, if not empty, is added as AttrEncoding.
func Attributes(e xoutbox.Event, encoding string) (map[string]string, error) {
	h := xoutbox.MessageHeaders(e)
	limit := maxAttributes
	if encoding != "" {
		limit--
	}
	fits := len(h) <= limit
	for k, v := range h {
		if !fits {
			break
		}
		fits = validName(k) && v != "" && validText([]byte(v))
	}
	out := make(map[string]string, min(len(h), maxAttributes)+1)
	if fits {
		for k, v := range h {
			out[k] = v
		}
	} else {
		b, err := json.Marshal(h)
		if err != nil {
			return nil, err
		}
		out[AttrHeaders] = string(b)
	}
	if encoding != "" {
		out[AttrEncoding] = encoding
	}
	return out, nil
}

// validName applies the SQS/SNS attribute name rules.
func validName(k string) bool {
	if k == "" || len(k) > 256 || k[0] == '.' || k[len(k)-1] == '.' || strings.Contains(k, "..") {
		return false
	}
	lower := strings.ToLower(k)
	if strings.HasPrefix(lower, "aws.") || strings.HasPrefix(lower, "amazon.") {
		return false
	}
	return strings.IndexFunc(k, func(r rune) bool { return !strings.ContainsRune(nameChars, r) }) < 0
}

const nameChars = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-."

// permanentCodes are AWS error codes that retrying the same message cannot fix.
var permanentCodes = map[string]bool{
	"InvalidMessageContents":   true,
	"InvalidParameterValue":    true,
	"InvalidParameter":         true,
	"MessageTooLong":           true,
	"InvalidAttributeName":     true,
	"InvalidAttributeValue":    true,
	"InvalidBatchEntryId":      true,
	"BatchEntryIdsNotDistinct": true,
	"UnsupportedOperation":     true,
	"ValidationError":          true,
}

// IsPermanentCode reports whether an AWS error code is permanent.
func IsPermanentCode(code string) bool {
	return permanentCodes[code] || strings.HasSuffix(code, ".InvalidParameterValue")
}

// Classify marks errors that retrying cannot fix as permanent.
func Classify(err error) error {
	var api smithy.APIError
	if errors.As(err, &api) && IsPermanentCode(api.ErrorCode()) {
		return xoutbox.Permanent(err)
	}
	return err
}
