package loglize

import (
	"bufio"
	"errors"
	"os"
	"reflect"
	"runtime"
	"strings"
	"sync"
)

const contextLines = 5

// stackTracer is the interface of errors that carry their own stack (github.com/pkg/errors and similar).
type stackTracer interface{ StackTrace() []uintptr }

// newStacktrace captures the caller's stack, skipping `skip` frames and the SDK's own.
func newStacktrace(skip int, opts *ClientOptions) *Stacktrace {
	pcs := make([]uintptr, 100)
	n := runtime.Callers(skip+2, pcs)
	return stacktraceFromPCs(pcs[:n], opts)
}

func stacktraceFromPCs(pcs []uintptr, opts *ClientOptions) *Stacktrace {
	frames := runtime.CallersFrames(pcs)
	var out []Frame
	for {
		f, more := frames.Next()
		if f.Function != "" && !isSDKFrame(f.Function) {
			out = append(out, toFrame(f, opts))
		}
		if !more {
			break
		}
	}
	if len(out) == 0 {
		return nil
	}
	// runtime gives the newest call first; the protocol wants the oldest first
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	return &Stacktrace{Frames: out}
}

func isSDKFrame(fn string) bool {
	return strings.HasPrefix(fn, "github.com/qoolize-tech/loglize-go.") ||
		strings.HasPrefix(fn, "github.com/qoolize-tech/loglize-go/loglizehttp.")
}

func splitFunction(full string) (module, fn string) {
	// "github.com/acme/shop/orders.(*Service).Pay" -> "github.com/acme/shop/orders", "(*Service).Pay"
	slash := strings.LastIndex(full, "/")
	dot := strings.Index(full[slash+1:], ".")
	if dot < 0 {
		return "", full
	}
	return full[:slash+1+dot], full[slash+1+dot+1:]
}

func toFrame(f runtime.Frame, opts *ClientOptions) Frame {
	module, fn := splitFunction(f.Function)
	fr := Frame{Function: fn, Module: module, AbsPath: f.File, Lineno: f.Line}
	fr.Filename = shortPath(f.File, module)
	fr.InApp = isInApp(module, opts)
	if opts == nil || opts.IncludeSourceContext {
		fr.PreContext, fr.ContextLine, fr.PostContext = sourceContext(f.File, f.Line)
	}
	return fr
}

func shortPath(file, module string) string {
	if i := strings.LastIndex(module, "/"); i >= 0 {
		if j := strings.Index(file, module[:i]); j >= 0 {
			return file[j:]
		}
	}
	if i := strings.LastIndex(file, "/"); i >= 0 {
		return file[i+1:]
	}
	return file
}

func isInApp(module string, opts *ClientOptions) bool {
	if opts != nil {
		for _, p := range opts.InAppInclude {
			if strings.HasPrefix(module, p) {
				return true
			}
		}
		for _, p := range opts.InAppExclude {
			if strings.HasPrefix(module, p) {
				return false
			}
		}
	}
	if module == "main" {
		return true
	}
	// standard library: no dot in the first path element
	first := module
	if i := strings.Index(module, "/"); i >= 0 {
		first = module[:i]
	}
	if !strings.Contains(first, ".") {
		return false
	}
	if strings.Contains(module, "/vendor/") {
		return false
	}
	if opts != nil && opts.mainModule != "" {
		return strings.HasPrefix(module, opts.mainModule)
	}
	return true
}

var (
	fileCache   = map[string][]string{}
	fileCacheMu sync.Mutex
)

func sourceContext(path string, line int) (pre []string, ctx string, post []string) {
	if path == "" || line <= 0 {
		return
	}
	fileCacheMu.Lock()
	lines, ok := fileCache[path]
	if !ok {
		if len(fileCache) > 500 {
			fileCache = map[string][]string{}
		}
		if f, err := os.Open(path); err == nil {
			sc := bufio.NewScanner(f)
			sc.Buffer(make([]byte, 64*1024), 1024*1024)
			for sc.Scan() {
				lines = append(lines, sc.Text())
			}
			f.Close()
		}
		fileCache[path] = lines
	}
	fileCacheMu.Unlock()
	if line > len(lines) {
		return
	}
	i := line - 1
	trim := func(s string) string {
		if len(s) > 500 {
			return s[:500]
		}
		return s
	}
	for k := max(0, i-contextLines); k < i; k++ {
		pre = append(pre, trim(lines[k]))
	}
	ctx = trim(lines[i])
	for k := i + 1; k < len(lines) && k <= i+contextLines; k++ {
		post = append(post, trim(lines[k]))
	}
	return
}

// exceptionsFromError builds the exception chain of err: errors.Unwrap chains and errors.Join groups.
// The returned slice ends with err itself (the protocol's order).
func exceptionsFromError(err error, mech Mechanism, withStack bool, skip int, opts *ClientOptions) []Exception {
	var out []Exception
	seen := map[error]bool{}
	var add func(e error, m Mechanism, parent *int, depth int)
	add = func(e error, m Mechanism, parent *int, depth int) {
		if e == nil || len(out) >= 10 {
			return
		}
		if comparable(e) {
			if seen[e] {
				return
			}
			seen[e] = true
		}
		id := len(out)
		m.ExceptionID = id
		m.ParentID = parent
		ex := Exception{Type: typeName(e), Value: e.Error()}
		if st, ok := e.(stackTracer); ok {
			ex.Stacktrace = stacktraceFromPCs(st.StackTrace(), opts)
		}
		joined, isJoin := e.(interface{ Unwrap() []error })
		if isJoin {
			m.IsExceptionGroup = true
		}
		mm := m
		ex.Mechanism = &mm
		out = append(out, ex)
		pid := id
		if isJoin {
			for i, sub := range joined.Unwrap() {
				add(sub, Mechanism{Type: "chained", Handled: m.Handled, Source: "errors[" + itoa(i) + "]"}, &pid, depth+1)
			}
			return
		}
		if inner := errors.Unwrap(e); inner != nil {
			add(inner, Mechanism{Type: "chained", Handled: m.Handled, Source: "Unwrap()"}, &pid, depth+1)
		}
	}
	add(err, mech, nil, 0)
	if withStack && len(out) > 0 && out[0].Stacktrace == nil {
		out[0].Stacktrace = newStacktrace(skip+1, opts)
	}
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	return out
}

func comparable(e error) bool {
	return reflect.TypeOf(e).Comparable()
}

func typeName(e error) string {
	t := reflect.TypeOf(e)
	name := t.String()
	if name == "*errors.errorString" || name == "*fmt.wrapError" || name == "*fmt.wrapErrors" || name == "*errors.joinError" {
		return "error"
	}
	return name
}

func itoa(i int) string {
	const digits = "0123456789"
	if i < 10 {
		return digits[i : i+1]
	}
	return itoa(i/10) + digits[i%10:i%10+1]
}
