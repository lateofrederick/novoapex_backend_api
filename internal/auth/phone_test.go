package auth

import "testing"

func TestNormalizeGhanaMobile(t *testing.T) {
	valid := []struct {
		in   string
		want string
	}{
		{"+233241234567", "+233241234567"},
		{"+233 24 123 4567", "+233241234567"},
		{"+233-55-501-0102", "+233555010102"},
		{"+233200000001", "+233200000001"},
		{"+233200009999", "+233200009999"},
		{"+233501234567", "+233501234567"},
		{"+233271234567", "+233271234567"},
	}
	for _, tc := range valid {
		got, err := NormalizeGhanaMobile(tc.in)
		if err != nil {
			t.Errorf("NormalizeGhanaMobile(%q) unexpected err: %v", tc.in, err)
			continue
		}
		if got != tc.want {
			t.Errorf("NormalizeGhanaMobile(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	invalid := []string{
		"",
		"+233",
		"0241234567",       // missing +233 E.164 prefix
		"233241234567",     // missing +
		"+233302123456",    // Accra fixed line, not mobile
		"+14155552671",     // US number
		"+2348012345678",   // Nigeria number
		"+23324123456",     // too short
		"+23324123456789",  // too long
		"+233000000000",    // invalid prefix
		"not-a-phone-num",  // garbage
	}
	for _, in := range invalid {
		if got, err := NormalizeGhanaMobile(in); err == nil {
			t.Errorf("NormalizeGhanaMobile(%q) = %q, want error", in, got)
		}
	}
}

func TestMaskPhone(t *testing.T) {
	if got := MaskPhone("+233241234567"); got != "+23324•••4567" {
		t.Errorf("MaskPhone = %q, want +23324•••4567", got)
	}
	if got := MaskPhone("1234"); got != "••••" {
		t.Errorf("MaskPhone short = %q, want ••••", got)
	}
}
