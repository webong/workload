package cli

import (
	"bytes"
	"context"
	"encoding/csv"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/webong/workload/oci"
)

// SecretResolver returns the value of a secret reference.
type SecretResolver func(ctx context.Context, ref string) (string, error)

// SecretEnv resolves each secret into a NAME=value entry for the CLI process environment,
// so values never appear in arguments. An engine without a resolver refuses secrets.
func SecretEnv(ctx context.Context, resolve SecretResolver, secrets []oci.SecretRef) ([]string, error) {
	var env []string
	for _, s := range secrets {
		if resolve == nil {
			return nil, oci.Unsupported(oci.OpCreate, "no secret resolver is configured")
		}
		value, err := resolve(ctx, s.Ref)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, oci.Canceled(oci.OpCreate, ctxErr)
			}
			return nil, &oci.Error{Code: oci.CodeFailed, Op: oci.OpCreate, Field: "secrets", Msg: "secret reference could not be resolved"}
		}
		env = append(env, s.Name+"="+value)
	}
	return env, nil
}

// FirstLine returns the first line of s, at most 300 bytes.
func FirstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i]
	}
	if len(s) > 300 {
		s = s[:300]
	}
	return s
}

// ErrorText is the text a failed command explains itself with: stderr, else stdout.
func ErrorText(res Result) string {
	text := strings.TrimSpace(string(res.Stderr))
	if text == "" {
		text = strings.TrimSpace(string(res.Stdout))
	}
	return text
}

// LastLine returns the last non-empty line, so warnings printed before a value are ignored.
func LastLine(b []byte) []byte {
	lines := bytes.Split(bytes.TrimSpace(b), []byte("\n"))
	return bytes.TrimSpace(lines[len(lines)-1])
}

// JSONStart returns b from its first '{' or '[', so warnings printed before a JSON
// document are ignored even when the document spans several lines.
func JSONStart(b []byte) []byte {
	if i := bytes.IndexAny(b, "{["); i >= 0 {
		return b[i:]
	}
	return b
}

// CSVLine joins fields as one CSV record, quoting those that need it.
func CSVLine(fields []string) string {
	var b strings.Builder
	w := csv.NewWriter(&b)
	_ = w.Write(fields)
	w.Flush()
	return strings.TrimRight(b.String(), "\n")
}

// NormalizeArch maps architecture names to Go's.
func NormalizeArch(a string) string {
	switch strings.ToLower(strings.TrimSpace(a)) {
	case "x86_64", "x86-64", "amd64":
		return "amd64"
	case "aarch64", "arm64":
		return "arm64"
	}
	return strings.ToLower(strings.TrimSpace(a))
}

// FirstNonEmpty returns the first value that is not blank.
func FirstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

// ParseSize reads sizes such as "12.5MiB" or "1GB".
func ParseSize(s string) int64 {
	s = strings.TrimSpace(s)
	units := []struct {
		suffix string
		mult   float64
	}{{"TiB", 1 << 40}, {"GiB", 1 << 30}, {"MiB", 1 << 20}, {"KiB", 1 << 10}, {"TB", 1e12}, {"GB", 1e9}, {"MB", 1e6}, {"kB", 1e3}, {"KB", 1e3}, {"B", 1}}
	for _, u := range units {
		if strings.HasSuffix(s, u.suffix) {
			v, err := strconv.ParseFloat(strings.TrimSpace(strings.TrimSuffix(s, u.suffix)), 64)
			if err != nil {
				return 0
			}
			return int64(v * u.mult)
		}
	}
	v, _ := strconv.ParseInt(s, 10, 64)
	return v
}

// ParseTime reads an RFC 3339 time; zero and unparsable times are the zero time.
func ParseTime(s string) time.Time {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil || t.Year() <= 1 {
		return time.Time{}
	}
	return t
}

// SortedKeys returns the keys of m in order.
func SortedKeys[T any](m map[string]T) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// HasLabels reports whether have contains every label in want.
func HasLabels(have, want map[string]string) bool {
	for k, v := range want {
		if got, ok := have[k]; !ok || got != v {
			return false
		}
	}
	return true
}
