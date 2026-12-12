package auth

import (
	"errors"
	"strings"

	"github.com/nyaruka/phonenumbers"
)

var ErrInvalidGhanaMobile = errors.New("phone must be a valid E.164 Ghana mobile number")

// NormalizeGhanaMobile parses raw as an E.164 phone number, verifies it is a
// valid Ghana (+233) mobile number, and returns its canonical E.164 form
// (e.g. "+233241234567"). Landlines, shortcodes, non-Ghana numbers, and
// non-E.164 strings are rejected.
func NormalizeGhanaMobile(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if !strings.HasPrefix(trimmed, "+") {
		return "", ErrInvalidGhanaMobile
	}
	num, err := phonenumbers.Parse(trimmed, "")
	if err != nil {
		return "", ErrInvalidGhanaMobile
	}
	if num.GetCountryCode() != 233 || !phonenumbers.IsValidNumberForRegion(num, "GH") {
		return "", ErrInvalidGhanaMobile
	}
	nt := phonenumbers.GetNumberType(num)
	if nt != phonenumbers.MOBILE && nt != phonenumbers.FIXED_LINE_OR_MOBILE {
		return "", ErrInvalidGhanaMobile
	}
	return phonenumbers.Format(num, phonenumbers.E164), nil
}

// MaskPhone hides the middle digits of a phone number for safe structured logging
// (e.g. "+233241234567" -> "+23324•••4567").
func MaskPhone(phone string) string {
	s := strings.TrimSpace(phone)
	runes := []rune(s)
	n := len(runes)
	if n <= 4 {
		return "••••"
	}
	if n <= 8 {
		return string(runes[:2]) + "•••" + string(runes[n-2:])
	}
	return string(runes[:6]) + "•••" + string(runes[n-4:])
}
