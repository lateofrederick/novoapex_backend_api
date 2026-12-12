package handlers

import (
	"github.com/novoapex/novoapex-backend-api/internal/auth"
	"net/http"
	"testing"
	"time"
)

func TestCustomersCursorKeepsTenantAndTimestampTies(t *testing.T) {
	e := ep_startTest(t)
	biz := e.F.Business()
	other := e.F.Business()
	at := time.Now().UTC().Truncate(time.Millisecond)
	for i := 0; i < 5; i++ {
		c := e.F.Customer(biz.ID)
		ep_setCustomerLastContact(t, e, c.ID, at)
	}
	for i := 0; i < 3; i++ {
		c := e.F.Customer(other.ID)
		ep_setCustomerLastContact(t, e, c.ID, at)
	}
	h := ep_mount(t, "/customers", NewCustomers(e.Pool))
	claims := &auth.Claims{Phone: biz.OwnerPhone, BusinessID: biz.ID}
	cursor := ""
	seen := map[string]bool{}
	for page := 0; page < 4; page++ {
		rec := ep_do(t, h, http.MethodGet, "/customers?limit=2&cursor="+cursor, claims)
		if rec.Code != 200 {
			t.Fatalf("status=%d %s", rec.Code, rec.Body.String())
		}
		body := ep_decode(t, rec)
		data, ok := body["data"].([]any)
		if !ok {
			t.Fatalf("bad cursor response: %v", body)
		}
		for _, raw := range data {
			c := raw.(map[string]any)
			id := c["id"].(string)
			if seen[id] || c["businessId"] != biz.ID {
				t.Fatalf("duplicate or cross-tenant row: %v", c)
			}
			seen[id] = true
		}
		if more, _ := body["hasMore"].(bool); !more {
			break
		}
		cursor, ok = body["nextCursor"].(string)
		if !ok || cursor == "" {
			t.Fatal("missing next cursor")
		}
	}
	if len(seen) != 5 {
		t.Fatalf("visited %d customers, want 5", len(seen))
	}
	if rec := ep_do(t, h, http.MethodGet, "/customers?cursor=invalid", claims); rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid cursor status=%d", rec.Code)
	}
}
