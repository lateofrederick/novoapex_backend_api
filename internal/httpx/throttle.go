package httpx

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/redis/go-redis/v9"
)

// Throttle ports @nestjs/throttler v6.5.0 as wired in
// apps/mobile-api/src/mobile-api.module.ts:29-34 + APP_GUARD (lines 61-64):
// ThrottlerModule.forRoot([{ttl: 60_000, limit: 120}]) guards every route,
// and @Throttle({default:{limit:5, ttl:60_000}}) tightens the auth OTP routes
// (apps/mobile-api/src/auth/auth.controller.ts:16,25).
//
// Storage mirrors node_modules/@nestjs/throttler/dist/throttler.service.js
// (the default in-memory ThrottlerStorageService), including its decay
// semantics rather than a naive fixed window:
//   - every allowed hit increments totalHits AND schedules a -1 decrement one
//     window later (setExpirationTime's setTimeout);
//   - when totalHits exceeds limit the key becomes blocked for blockDuration
//     (= ttl by default): further hits neither count nor extend anything and
//     immediately raise ThrottlerException;
//   - when a blocked key's block expires, resetBlockdRequest zeroes its
//     counters, clears the pending decay timers (clearExpirationTimes) and
//     re-fires the request as a fresh hit.
//
// Identity uses the socket peer by default. Explicit trusted-proxy middleware
// may resolve an allowlisted forwarding chain. Route templates (or a shared
// method budget before routing) prevent resource IDs creating fresh budgets.
// Production routers attach Redis to share limits across API replicas.
//
// On block the guard sets Retry-After (seconds) then throws
// ThrottlerException('ThrottlerException: Too Many Requests', 429)
// (throttler.exception.js:5), which AllExceptionsFilter renders through the
// standard envelope — reproduced here via WriteError. Successful hits get the
// guard's X-RateLimit-Limit/-Remaining/-Reset headers (throttler.guard.js
// handleRequest, setHeaders defaults true).

const throttlerMessage = "ThrottlerException: Too Many Requests"

type throttleRecord struct {
	hits           int
	expiresAt      time.Time
	blockExpiresAt time.Time
	blocked        bool
	// gen invalidates pending decay timers on block reset
	// (clearExpirationTimes) without retaining the timers themselves.
	gen uint64
}

// Throttler is one named limit family (one Nest throttler entry).
// Safe for concurrent use.
type Throttler struct {
	name   string
	limit  int
	window time.Duration

	mu      sync.Mutex
	storage map[string]*throttleRecord
	redis   *redis.Client
}

// NewThrottler builds a limiter for one logical route. name participates in
// the storage key exactly like Nest's `${class}-${handler}-${name}` prefix.
func NewThrottler(name string, limit int, window time.Duration) *Throttler {
	return &Throttler{
		name:    name,
		limit:   limit,
		window:  window,
		storage: make(map[string]*throttleRecord),
	}
}

// WithRedis shares budgets across API replicas. Redis failures fail closed.
// Configure this while constructing the router, before serving requests.
func (t *Throttler) WithRedis(client *redis.Client) *Throttler { t.redis = client; return t }

var throttleScript = redis.NewScript(`
local clock = redis.call('TIME')
local now = tonumber(clock[1])*1000 + math.floor(tonumber(clock[2])/1000)
local window = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])
local blocked = redis.call('PTTL', KEYS[2])
if blocked > 0 then return {limit+1, math.ceil(window/1000), math.ceil(blocked/1000), 1} end
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now-window)
local count = redis.call('ZCARD', KEYS[1])
if count >= limit then
 redis.call('SET',KEYS[2],'1','PX',window)
 return {count+1, math.ceil(window/1000), math.ceil(window/1000), 1}
end
local sequence = redis.call('INCR',KEYS[3])
redis.call('PEXPIRE',KEYS[3],window)
redis.call('ZADD',KEYS[1],now,tostring(now)..':'..tostring(sequence))
redis.call('PEXPIRE',KEYS[1],window)
return {count+1, math.ceil(window/1000), 0, 0}
`)

// Middleware applies the throttle before next.
func (t *Throttler) Middleware(next http.Handler) http.Handler {
	return t.middleware(next, func(*http.Request) string { return t.name })
}

// PerRouteMiddleware keys by method and resolved route template. When routing
// has not resolved the template yet, requests share the method budget.
func (t *Throttler) PerRouteMiddleware(next http.Handler) http.Handler {
	return t.middleware(next, func(r *http.Request) string {
		pattern := ""
		if route := chi.RouteContext(r.Context()); route != nil {
			pattern = route.RoutePattern()
		}
		// Before chi has resolved a handler, use a shared method budget.
		// A literal resource ID must never allocate a new rate-limit bucket.
		return t.name + "-" + r.Method + " " + pattern
	})
}

func (t *Throttler) middleware(next http.Handler, scope func(*http.Request) string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tracker := ThrottleTracker(r)
		key := throttleStorageKey(scope(r), tracker)

		var totalHits, timeToExpire, timeToBlockExpire int
		var blocked bool
		if t.redis == nil {
			totalHits, timeToExpire, timeToBlockExpire, blocked = t.increment(key)
		} else {
			prefix := "http-throttle:{" + key + "}"
			values, err := throttleScript.Run(r.Context(), t.redis, []string{prefix + ":hits", prefix + ":blocked", prefix + ":sequence"}, max(t.window.Milliseconds(), 1), t.limit).Int64Slice()
			if err != nil || len(values) != 4 {
				WriteError(w, r, NewHTTPException(http.StatusServiceUnavailable, "Rate limiting is temporarily unavailable"))
				return
			}
			totalHits, timeToExpire, timeToBlockExpire, blocked = int(values[0]), int(values[1]), int(values[2]), values[3] != 0
		}

		if blocked {
			// throttler.guard.js: Retry-After precedes the exception.
			w.Header().Set("Retry-After", strconv.Itoa(timeToBlockExpire))
			WriteError(w, r, NewHTTPException(http.StatusTooManyRequests, throttlerMessage))
			return
		}

		w.Header().Set("X-RateLimit-Limit", strconv.Itoa(t.limit))
		w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(max(0, t.limit-totalHits)))
		w.Header().Set("X-RateLimit-Reset", strconv.Itoa(timeToExpire))

		next.ServeHTTP(w, r)
	})
}

// increment mirrors ThrottlerStorageService.increment line for line.
func (t *Throttler) increment(key string) (totalHits, timeToExpire, timeToBlockExpire int, blocked bool) {
	now := time.Now()

	t.mu.Lock()
	defer t.mu.Unlock()

	rec, ok := t.storage[key]
	if !ok {
		rec = &throttleRecord{expiresAt: now.Add(t.window)}
		t.storage[key] = rec
	}

	timeToExpire = secondsUntil(rec.expiresAt, now)
	if timeToExpire <= 0 {
		rec.expiresAt = now.Add(t.window)
		timeToExpire = secondsUntil(rec.expiresAt, now)
	}

	if !rec.blocked {
		rec.hits++
		t.scheduleDecay(key, rec.gen) // setExpirationTime: this hit ages out after one window
	}

	if rec.hits > t.limit && !rec.blocked {
		rec.blocked = true
		rec.blockExpiresAt = now.Add(t.window) // blockDuration defaults to ttl
	}

	// Node computes timeToBlockExpire BEFORE any unblock reset and returns
	// that (possibly stale) value.
	timeToBlockExpire = secondsUntil(rec.blockExpiresAt, now)
	if timeToBlockExpire <= 0 && rec.blocked {
		// resetBlockdRequest: isBlocked=false, totalHits=0,
		// clearExpirationTimes — then fireHitCount for this request.
		rec.blocked = false
		rec.hits = 0
		rec.gen++ // clearExpirationTimes: earlier decay timers become no-ops
		rec.hits++
		t.scheduleDecay(key, rec.gen)
	}

	return rec.hits, timeToExpire, timeToBlockExpire, rec.blocked
}

// scheduleDecay registers one -1 decrement a full window out (mirrors
// setExpirationTime's setTimeout). Timers are not retained, and a record whose
// hits have fully decayed — with any block lapsed — is dropped, so memory stays
// bounded by the set of currently active clients.
func (t *Throttler) scheduleDecay(key string, gen uint64) {
	time.AfterFunc(t.window, func() {
		t.mu.Lock()
		defer t.mu.Unlock()
		rec, ok := t.storage[key]
		if !ok || rec.gen != gen {
			return
		}
		if rec.hits > 0 {
			rec.hits--
		}
		if rec.hits == 0 && (!rec.blocked || !time.Now().Before(rec.blockExpiresAt)) {
			delete(t.storage, key)
		}
	})
}

func secondsUntil(at, now time.Time) int {
	if !at.After(now) {
		return 0
	}
	return int(math.Ceil(at.Sub(now).Seconds()))
}

// ThrottleTracker uses the socket peer unless explicit trusted-proxy middleware
// has validated the forwarding chain. Headers alone never establish identity.
func ThrottleTracker(r *http.Request) string {
	if client, ok := r.Context().Value(trustedClientKey{}).(string); ok {
		return client
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

type trustedClientKey struct{}

// TrustedProxies accepts forwarding headers only from configured proxy peers.
// Walk right to left until the first untrusted hop so a client-supplied prefix
// cannot override the address appended by the trusted edge proxy.
func TrustedProxies(cidrs []string) (func(http.Handler) http.Handler, error) {
	var prefixes []netip.Prefix
	for _, value := range cidrs {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		prefix, err := netip.ParsePrefix(value)
		if err != nil {
			if address, parseErr := netip.ParseAddr(value); parseErr == nil {
				prefix = netip.PrefixFrom(address, address.BitLen())
			} else {
				return nil, fmt.Errorf("invalid trusted proxy %q: %w", value, err)
			}
		}
		prefixes = append(prefixes, prefix)
	}
	trusted := func(address netip.Addr) bool {
		for _, prefix := range prefixes {
			if prefix.Contains(address.Unmap()) {
				return true
			}
		}
		return false
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			peer, err := netip.ParseAddrPort(r.RemoteAddr)
			if err != nil || !trusted(peer.Addr()) {
				next.ServeHTTP(w, r)
				return
			}
			client := peer.Addr()
			parts := strings.Split(r.Header.Get("X-Forwarded-For"), ",")
			for i := len(parts) - 1; i >= 0 && trusted(client); i-- {
				hop, err := netip.ParseAddr(strings.TrimSpace(parts[i]))
				if err != nil {
					next.ServeHTTP(w, r)
					return
				}
				client = hop
			}
			ctx := context.WithValue(r.Context(), trustedClientKey{}, client.Unmap().String())
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}, nil
}

// throttleStorageKey mirrors generateKey: sha256 over
// `${class}-${handler}-${name}-${tracker}` with name already carrying the
// class-handler-default triple.
func throttleStorageKey(name, tracker string) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s-%s", name, tracker)))
	return hex.EncodeToString(sum[:])
}
