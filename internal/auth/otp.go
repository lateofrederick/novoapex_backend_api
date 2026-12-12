package auth

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	// OTPTTL is five minutes (300s).
	OTPTTL = 300 * time.Second

	// OTPResendCooldown is the per-phone minimum interval between OTP sends.
	OTPResendCooldown = 30 * time.Second

	// Per-phone send caps enforced in Redis.
	OTPMaxSendsPerHour = 5
	OTPMaxSendsPerDay  = 10

	// MaxAttempts burns an individual code after 5 wrong guesses.
	MaxAttempts = 5

	// Cross-resend lockout: 10 wrong codes within 1 hour locks the number for 1 hour.
	// Resending a code never resets these counters.
	MaxLockoutFailures = 10
	LockoutWindow      = time.Hour
	LockoutDuration    = time.Hour

	// Key formats.
	CodeKeyFmt       = "otp:%s"
	AttemptsKeyFmt   = "otp:attempts:%s"
	FailCountKeyFmt  = "otp:fail:1h:%s"
	LockoutKeyFmt    = "otp:lockout:%s"
	CooldownKeyFmt   = "otp:cooldown:%s"
	SendsHourKeyFmt  = "otp:sends:1h:%s"
	SendsDayKeyFmt   = "otp:sends:24h:%s"
	SMSDailyKeyFmt   = "otp:sms:daily:%s"
	hmacDomainPrefix = "novoapex:otp:v1:"

	otpCodeMin = 100000  // inclusive
	otpCodeMax = 1000000 // exclusive
)

// ErrOTPLockedOut is returned when a phone number is locked out after too many
// wrong OTP verification attempts across resends.
type ErrOTPLockedOut struct {
	RetryAfter int
}

func (e *ErrOTPLockedOut) Error() string {
	return fmt.Sprintf("too many failed verification attempts; retry after %ds", e.RetryAfter)
}

// Redis is the minimal command surface the OTP service needs. Keeping it an
// interface lets tests substitute an in-memory fake while production wires
// NewGoRedisAdapter around *redis.Client.
type Redis interface {
	// VerifyOTP atomically checks lockout, verifies the HMAC digest in constant
	// time, limits attempts across resends, and consumes a successful code.
	VerifyOTP(ctx context.Context, phone, code string) (bool, error)
	// Get returns the value and whether the key existed.
	Get(ctx context.Context, key string) (string, bool, error)
	// Incr applies INCR and returns the new value.
	Incr(ctx context.Context, key string) (int64, error)
	// Expire sets a TTL on an existing key.
	Expire(ctx context.Context, key string, ttl time.Duration) error
	// Del removes keys (any number).
	Del(ctx context.Context, keys ...string) error
	// MultiSetWithDelete atomically sets setKey with ttl and deletes delKeys.
	MultiSetWithDelete(ctx context.Context, setKey, setValue string, ttl time.Duration, delKeys ...string) error
}

// OTPSendLimiter is an optional interface implemented by Redis-backed stores
// (GoRedisAdapter and test fakes) to enforce per-phone send cooldowns/quotas
// and the global daily SMS spend/volume cap.
type OTPSendLimiter interface {
	CheckAndRecordSend(ctx context.Context, phone string) (retryAfter int, err error)
	CheckAndRecordSMSDailyCap(ctx context.Context, dailyCap int) (allowed bool, count int64, err error)
}

type hmacSecretProvider interface {
	HMACSecret() string
}

// HashCode computes HMAC-SHA256(domain + secret, phone + ":" + code) as a
// lowercase hex string. Plaintext OTP codes are never stored in Redis.
func HashCode(secret, phone, code string) string {
	mac := hmac.New(sha256.New, []byte(hmacDomainPrefix+secret))
	_, _ = mac.Write([]byte(phone + ":" + code))
	return hex.EncodeToString(mac.Sum(nil))
}

// ConstantTimeDigestEqual compares two hex HMAC digests without timing leaks.
func ConstantTimeDigestEqual(a, b string) bool {
	if len(a) == 0 || len(a) != len(b) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

// GoRedisAdapter wires a *redis.Client into the Redis and OTPSendLimiter interfaces.
type GoRedisAdapter struct {
	client *redis.Client
	secret string
}

// NewGoRedisAdapter wraps a go-redis client with an empty HMAC secret (for tests).
func NewGoRedisAdapter(client *redis.Client) *GoRedisAdapter {
	return &GoRedisAdapter{client: client}
}

// NewGoRedisAdapterWithSecret wraps a go-redis client with the HMAC secret used
// to hash OTP codes before storing them in Redis.
func NewGoRedisAdapterWithSecret(client *redis.Client, secret string) *GoRedisAdapter {
	return &GoRedisAdapter{client: client, secret: secret}
}

func (a *GoRedisAdapter) HMACSecret() string { return a.secret }

func (a *GoRedisAdapter) Get(ctx context.Context, key string) (string, bool, error) {
	v, err := a.client.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("auth: redis GET %s: %w", key, err)
	}
	return v, true, nil
}

func (a *GoRedisAdapter) Incr(ctx context.Context, key string) (int64, error) {
	n, err := a.client.Incr(ctx, key).Result()
	if err != nil {
		return 0, fmt.Errorf("auth: redis INCR %s: %w", key, err)
	}
	return n, nil
}

func (a *GoRedisAdapter) Expire(ctx context.Context, key string, ttl time.Duration) error {
	if err := a.client.Expire(ctx, key, ttl).Err(); err != nil {
		return fmt.Errorf("auth: redis EXPIRE %s: %w", key, err)
	}
	return nil
}

func (a *GoRedisAdapter) Del(ctx context.Context, keys ...string) error {
	if len(keys) == 0 {
		return nil
	}
	if err := a.client.Del(ctx, keys...).Err(); err != nil {
		return fmt.Errorf("auth: redis DEL %s: %w", strings.Join(keys, ","), err)
	}
	return nil
}

// MultiSetWithDelete commits SET <setKey> <setValue> EX <ttl> + DEL <delKeys>
// atomically via TxPipeline.
func (a *GoRedisAdapter) MultiSetWithDelete(ctx context.Context, setKey, setValue string, ttl time.Duration, delKeys ...string) error {
	pipe := a.client.TxPipeline()
	pipe.Set(ctx, setKey, setValue, ttl)
	if len(delKeys) > 0 {
		pipe.Del(ctx, delKeys...)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("auth: redis MULTI set+del: %w", err)
	}
	return nil
}

// Key builders.
func OTPCodeKey(phone string) string      { return fmt.Sprintf(CodeKeyFmt, phone) }
func OTPAttemptsKey(phone string) string  { return fmt.Sprintf(AttemptsKeyFmt, phone) }
func OTPFailCountKey(phone string) string { return fmt.Sprintf(FailCountKeyFmt, phone) }
func OTPLockoutKey(phone string) string   { return fmt.Sprintf(LockoutKeyFmt, phone) }
func OTPCooldownKey(phone string) string  { return fmt.Sprintf(CooldownKeyFmt, phone) }
func OTPSendsHourKey(phone string) string { return fmt.Sprintf(SendsHourKeyFmt, phone) }
func OTPSendsDayKey(phone string) string  { return fmt.Sprintf(SendsDayKeyFmt, phone) }
func OTPSMSDailyKey(day string) string    { return fmt.Sprintf(SMSDailyKeyFmt, day) }

// RandomCode draws a cryptographically secure 6-digit decimal code in [100000, 999999].
func RandomCode() (string, error) {
	n, err := rand.Int(rand.Reader, big.NewInt(otpCodeMax-otpCodeMin))
	if err != nil {
		return "", fmt.Errorf("auth: otp randomness: %w", err)
	}
	return fmt.Sprintf("%06d", int(n.Int64())+otpCodeMin), nil
}

// Generate draws a fresh 6-digit code and stores its HMAC-SHA256 digest in
// Redis with OTPTTL. It resets the per-code attempt counter but NEVER resets
// the cross-resend failure/lockout counters.
func Generate(ctx context.Context, r Redis, phone string) (string, error) {
	code, err := RandomCode()
	if err != nil {
		return "", err
	}
	if err := Store(ctx, r, phone, code); err != nil {
		return "", err
	}
	return code, nil
}

// Store writes the HMAC-SHA256 digest of code and resets only the per-code
// attempt counter in one atomic transaction.
func Store(ctx context.Context, r Redis, phone, code string) error {
	secret := ""
	if sp, ok := r.(hmacSecretProvider); ok {
		secret = sp.HMACSecret()
	}
	digest := HashCode(secret, phone, code)
	return r.MultiSetWithDelete(ctx, OTPCodeKey(phone), digest, OTPTTL, OTPAttemptsKey(phone))
}

// Verify checks lockout, compares the HMAC digest in constant time, updates
// cross-resend failure counters on mismatch, and consumes the code atomically
// on match.
func Verify(ctx context.Context, r Redis, phone, code string) (bool, error) {
	return r.VerifyOTP(ctx, phone, code)
}

var consumeOTPScript = redis.NewScript(`
local stored = redis.call('GET', KEYS[1])
if not stored or stored ~= ARGV[1] then return 0 end
redis.call('DEL', KEYS[1], KEYS[2])
return 1
`)

var recordOTPFailureScript = redis.NewScript(`
local failCount = redis.call('INCR', KEYS[3])
if failCount == 1 then
    redis.call('EXPIRE', KEYS[3], tonumber(ARGV[3]))
end
if failCount >= tonumber(ARGV[2]) then
    redis.call('SET', KEYS[4], '1', 'EX', tonumber(ARGV[4]))
    redis.call('DEL', KEYS[1], KEYS[2])
    return tonumber(ARGV[4])
end
if redis.call('EXISTS', KEYS[1]) == 1 then
    local attempts = redis.call('INCR', KEYS[2])
    if attempts == 1 then
        local ttl = redis.call('PTTL', KEYS[1])
        if ttl > 0 then redis.call('PEXPIRE', KEYS[2], ttl) end
    end
    if attempts >= tonumber(ARGV[1]) then
        redis.call('DEL', KEYS[1], KEYS[2])
    end
end
return 0
`)

func (a *GoRedisAdapter) VerifyOTP(ctx context.Context, phone, code string) (bool, error) {
	lockTTL, err := a.client.TTL(ctx, OTPLockoutKey(phone)).Result()
	if err != nil {
		return false, fmt.Errorf("auth: check OTP lockout: %w", err)
	}
	if lockTTL > 0 {
		secs := int(lockTTL.Seconds())
		if secs < 1 {
			secs = 1
		}
		return false, &ErrOTPLockedOut{RetryAfter: secs}
	}

	stored, exists, err := a.Get(ctx, OTPCodeKey(phone))
	if err != nil {
		return false, err
	}
	if !exists || stored == "" {
		return false, nil
	}

	candidate := HashCode(a.secret, phone, code)
	if ConstantTimeDigestEqual(stored, candidate) {
		// Atomic compare-and-delete prevents concurrent replay of one valid code.
		consumed, err := consumeOTPScript.Run(
			ctx,
			a.client,
			[]string{OTPCodeKey(phone), OTPAttemptsKey(phone)},
			stored,
		).Int()
		if err != nil {
			return false, fmt.Errorf("auth: atomic OTP consume: %w", err)
		}
		return consumed == 1, nil
	}

	lockoutSecs, err := recordOTPFailureScript.Run(
		ctx,
		a.client,
		[]string{OTPCodeKey(phone), OTPAttemptsKey(phone), OTPFailCountKey(phone), OTPLockoutKey(phone)},
		MaxAttempts,
		MaxLockoutFailures,
		int(LockoutWindow.Seconds()),
		int(LockoutDuration.Seconds()),
	).Int()
	if err != nil {
		return false, fmt.Errorf("auth: record OTP failure: %w", err)
	}
	if lockoutSecs > 0 {
		return false, &ErrOTPLockedOut{RetryAfter: lockoutSecs}
	}
	return false, nil
}

var sendRateLimitScript = redis.NewScript(`
local cd = redis.call('TTL', KEYS[1])
if cd > 0 then return cd end

local hourCount = tonumber(redis.call('GET', KEYS[2]) or '0')
if hourCount >= tonumber(ARGV[2]) then
    local ttl = redis.call('TTL', KEYS[2])
    if ttl < 1 then ttl = 3600 end
    return ttl
end

local dayCount = tonumber(redis.call('GET', KEYS[3]) or '0')
if dayCount >= tonumber(ARGV[3]) then
    local ttl = redis.call('TTL', KEYS[3])
    if ttl < 1 then ttl = 86400 end
    return ttl
end

redis.call('SET', KEYS[1], '1', 'EX', tonumber(ARGV[1]))
local newHour = redis.call('INCR', KEYS[2])
if newHour == 1 then redis.call('EXPIRE', KEYS[2], 3600) end
local newDay = redis.call('INCR', KEYS[3])
if newDay == 1 then redis.call('EXPIRE', KEYS[3], 86400) end
return 0
`)

// CheckAndRecordSend atomically enforces the per-phone 30s cooldown, 5/hour,
// and 10/day OTP send limits in Redis. Returns retryAfter > 0 when blocked.
func (a *GoRedisAdapter) CheckAndRecordSend(ctx context.Context, phone string) (int, error) {
	retryAfter, err := sendRateLimitScript.Run(
		ctx,
		a.client,
		[]string{OTPCooldownKey(phone), OTPSendsHourKey(phone), OTPSendsDayKey(phone)},
		int(OTPResendCooldown.Seconds()),
		OTPMaxSendsPerHour,
		OTPMaxSendsPerDay,
	).Int()
	if err != nil {
		return 0, fmt.Errorf("auth: otp send limit check: %w", err)
	}
	return retryAfter, nil
}

var smsDailyCapScript = redis.NewScript(`
local cap = tonumber(ARGV[1])
if cap <= 0 then return {0, 0} end
local cur = tonumber(redis.call('GET', KEYS[1]) or '0')
if cur >= cap then return {0, cur} end
local next = redis.call('INCR', KEYS[1])
if next == 1 then redis.call('EXPIRE', KEYS[1], 90000) end
return {1, next}
`)

// CheckAndRecordSMSDailyCap enforces the global daily SMS cap in Redis.
// Returns allowed=false when the cap has been reached (auto-disabling SMS).
func (a *GoRedisAdapter) CheckAndRecordSMSDailyCap(ctx context.Context, dailyCap int) (bool, int64, error) {
	if dailyCap <= 0 {
		return false, 0, nil
	}
	dayKey := OTPSMSDailyKey(time.Now().UTC().Format("2006-01-02"))
	vals, err := smsDailyCapScript.Run(ctx, a.client, []string{dayKey}, dailyCap).Int64Slice()
	if err != nil || len(vals) != 2 {
		return false, 0, fmt.Errorf("auth: sms daily cap check: %w", err)
	}
	return vals[0] == 1, vals[1], nil
}
