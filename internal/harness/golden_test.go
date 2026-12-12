package harness

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestGoldenCreatesThenMatches(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "response.json")

	payload := []byte(`{"amount": 19.99, "currency": "GHS", "items": ["a", "b"]}`)

	writeGolden(path, normalizeJSON(t, payload))

	if _, err := os.Stat(path); err != nil {
		t.Fatalf("golden file not created: %v", err)
	}

	assertGoldenAt(t, path, payload)
}

func TestGoldenKeyOrderInsensitive(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "reordered.json")

	writeGolden(path, normalizeJSON(t, []byte(`{"amount": 19.99, "currency": "GHS"}`)))
	assertGoldenAt(t, path, []byte(`{"currency": "GHS", "amount": 19.99}`))
}

func TestGoldenArrayOrderSensitive(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "ordered.json")

	writeGolden(path, normalizeJSON(t, []byte(`{"ids": [1, 2]}`)))

	reordered := []byte(`{"ids": [2, 1]}`)
	got := normalizeJSON(t, reordered)
	rawWant, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	want := normalizeJSON(t, rawWant)
	if diffs := diffPaths("$", want, got); len(diffs) == 0 {
		t.Error("array reordering must be detected as mismatch")
	}
}

func TestGoldenScalarMismatchDetected(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "scalar.json")

	writeGolden(path, normalizeJSON(t, []byte(`{"total": 100}`)))

	got := normalizeJSON(t, []byte(`{"total": 200}`))
	rawWant, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	want := normalizeJSON(t, rawWant)

	var wantVal, gotVal any
	if err := jsonUnmarshal(want, &wantVal); err != nil {
		t.Fatalf("unmarshal want: %v", err)
	}
	if err := jsonUnmarshal(got, &gotVal); err != nil {
		t.Fatalf("unmarshal got: %v", err)
	}

	diffs := diffPaths("$", wantVal, gotVal)
	if len(diffs) == 0 {
		t.Fatal("expected mismatch to be detected")
	}
	if !strings.Contains(diffs[0], "$.total") || !strings.Contains(diffs[0], "100") {
		t.Errorf("diff should point at $.total with want value, got: %q", diffs[0])
	}
}

func TestGoldenUpdateModeRewrites(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "updatable.json")

	writeGolden(path, normalizeJSON(t, []byte(`{"v": 1}`)))

	t.Setenv(updateGoldenEnv, "true")
	assertGoldenAt(t, path, []byte(`{"v": 2}`))
	t.Setenv(updateGoldenEnv, "")

	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read updated golden: %v", err)
	}
	if !strings.Contains(string(content), `"v":2`) && !strings.Contains(string(content), `"v": 2`) {
		t.Errorf("golden not rewritten, content = %s", content)
	}
}

func jsonUnmarshal(b []byte, v any) error {
	return json.Unmarshal(b, v)
}

func TestGoldenMissingFixtureFailsWithoutCreatingExpectation(t *testing.T) {
	if path := os.Getenv("NOVOAPEX_MISSING_GOLDEN_CHILD"); path != "" {
		assertGoldenAt(t, path, []byte(`{"unsafe_output":true}`))
		return
	}
	path := filepath.Join(t.TempDir(), "missing.json")
	cmd := exec.Command(os.Args[0], "-test.run=^TestGoldenMissingFixtureFailsWithoutCreatingExpectation$")
	cmd.Env = append(os.Environ(), "NOVOAPEX_MISSING_GOLDEN_CHILD="+path, "UPDATE_GOLDEN=")
	output, err := cmd.CombinedOutput()
	if err == nil || !strings.Contains(string(output), "missing golden") {
		t.Fatalf("missing fixture did not fail explicitly: %v %s", err, output)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("missing expectation was created: %v", err)
	}
}
