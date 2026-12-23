package httpapi

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"testing"
	"time"
)

func TestWebhookSignatureUsesOriginalBody(t *testing.T) {
	raw := []byte(`{"id":"evt_1"}`)
	now := time.Now()
	for _, gateway := range []string{"atlas", "boreal"} {
		h := make(http.Header)
		m := hmac.New(sha256.New, []byte("secret"))
		if gateway == "atlas" {
			fmt.Fprintf(m, "%d.", now.Unix())
		}
		m.Write(raw)
		tag := hex.EncodeToString(m.Sum(nil))
		if gateway == "atlas" {
			h.Set("Atlas-Signature", fmt.Sprintf("t=%d,v1=%s", now.Unix(), tag))
		} else {
			h.Set("X-Boreal-Signature", tag)
		}
		if !verifyWebhook(gateway, "secret", h, raw, now) || verifyWebhook(gateway, "secret", h, []byte("{}"), now) {
			t.Fatalf("validação incorreta %s", gateway)
		}
	}
}
