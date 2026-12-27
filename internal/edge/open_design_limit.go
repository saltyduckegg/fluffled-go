package edge

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"regexp"
	"strings"
	"time"
)

// OpenDesign limit-response diagnostics and classification bounds. The peek
// cap bounds how much of an upstream 429/400 body classification and logging
// inspect; the log cap follows the existing compactErrorBody convention. The
// invalid-request cap bounds the separate prefix an OpenDesign 400 reads only to
// detect a provider invalid-request wrapper past the classification peek, so
// that fallback keeps working on wrappers whose marker sits beyond it.
const (
	openDesignLimitBodyCap          = 4096
	openDesignInvalidRequestBodyCap = 64 << 10
	openDesignBodyPeekLimit         = 200 * time.Millisecond
)

const (
	openDesignBranchShortTerm = "short_term_rate_limit"
	openDesignBranchWindow    = "window_exhausted"
	openDesignBranchBadReq    = "bad_request"
)

// openDesignLimitDecision is the classification of one OpenDesign 429 or 400
// response body. Only an explicit window/quota-exhaustion signal marks Window;
// an unknown, missing or non-JSON body stays a short-term limit.
type openDesignLimitDecision struct {
	Window  bool
	Branch  string
	Signal  string
	RetryAt time.Time
}

// peekResponseBody reads at most max bytes of resp.Body within timeout and puts
// the consumed prefix back in front of the remaining body, so pass-through and
// later reads still see the complete body. On timeout the attempt context is
// cancelled and the body is replaced by the prefix already received; that
// keeps a stalled 429/400 from delaying fallback or pass-through. Content-Length
// is dropped when the body was cut short. The returned bytes are the raw prefix
// (compressed for a gzip-encoded upstream body); pass-through keeps them and
// callers take a decoded inspection copy from plainLimitBody.
func peekResponseBody(resp *http.Response, max int, timeout time.Duration, cancel context.CancelFunc) []byte {
	prefix, _ := peekResponseBodyResult(resp, max, timeout, cancel)
	return prefix
}

// peekResponseBodyResult is peekResponseBody with whether the timeout cut the
// body short. A caller that must not forward a truncated body (the OpenDesign
// 400 invalid-request scan) checks truncated and falls back instead.
func peekResponseBodyResult(resp *http.Response, max int, timeout time.Duration, cancel context.CancelFunc) ([]byte, bool) {
	if resp == nil || resp.Body == nil || max <= 0 {
		return nil, false
	}
	original := resp.Body
	type readResult struct {
		data []byte
		err  error
	}
	done := make(chan readResult, 1)
	go func() {
		buf := make([]byte, max)
		n, err := io.ReadFull(original, buf)
		done <- readResult{data: buf[:n], err: err}
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case r := <-done:
		resp.Body = &prefixReadCloser{
			Reader: io.MultiReader(bytes.NewReader(r.data), original),
			Closer: original,
		}
		return r.data, false
	case <-timer.C:
		if cancel != nil {
			cancel()
		}
		var prefix []byte
		closed := false
		select {
		case r := <-done:
			prefix = r.data
		case <-time.After(50 * time.Millisecond):
			_ = original.Close()
			closed = true
			select {
			case r := <-done:
				prefix = r.data
			case <-time.After(time.Second):
			}
		}
		if !closed {
			_ = original.Close()
		}
		resp.Header.Del("Content-Length")
		resp.Body = io.NopCloser(bytes.NewReader(prefix))
		return prefix, true
	}
}

type prefixReadCloser struct {
	io.Reader
	io.Closer
}

// plainLimitBody returns the bytes classification and logging should inspect.
// A gzip-compressed upstream body (the edge forwards the client's
// Accept-Encoding, so the upstream may answer compressed) is decoded first, up
// to openDesignLimitBodyCap. The raw prefix is still what pass-through restores,
// so only the inspected copy changes.
func plainLimitBody(body []byte, header http.Header) []byte {
	return plainLimitBodyWithCap(body, header, openDesignLimitBodyCap)
}

// plainLimitBodyWithCap is plainLimitBody with an explicit decoded plaintext bound.
func plainLimitBodyWithCap(body []byte, header http.Header, limit int) []byte {
	if limit <= 0 {
		limit = openDesignLimitBodyCap
	}
	if len(body) == 0 || header == nil || !strings.EqualFold(strings.TrimSpace(header.Get("Content-Encoding")), "gzip") {
		return body
	}
	zr, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		return body
	}
	defer zr.Close()
	plain, err := io.ReadAll(io.LimitReader(zr, int64(limit)))
	if err != nil && len(plain) == 0 {
		return body
	}
	return plain
}

// classifyOpenDesignLimit inspects a bounded prefix of an OpenDesign 429/400
// body. A rate_limit_error is short-term regardless of Retry-After; explicit
// window/quota-exhaustion codes or wording start a window block; everything
// else stays short-term/conservative.
func classifyOpenDesignLimit(status int, body []byte, now time.Time) openDesignLimitDecision {
	if len(body) > openDesignLimitBodyCap {
		body = body[:openDesignLimitBodyCap]
	}
	typ, code, message, retryAt := extractOpenDesignLimitFields(body, now)
	raw := strings.ToLower(string(body))
	typeLower := strings.ToLower(strings.TrimSpace(typ))
	codeLower := strings.ToLower(strings.TrimSpace(code))
	msgLower := strings.ToLower(strings.TrimSpace(message))

	decision := openDesignLimitDecision{Branch: openDesignBranchShortTerm, Signal: "unknown"}
	if status == http.StatusBadRequest {
		decision.Branch = openDesignBranchBadReq
	}
	if typeLower == "rate_limit_error" || codeLower == "rate_limit_error" {
		decision.Signal = "rate_limit_error"
		return decision
	}
	if marker := firstWindowCode(typeLower, codeLower, raw); marker != "" {
		decision.Window = true
		decision.Branch = openDesignBranchWindow
		decision.Signal = marker
		decision.RetryAt = retryAt
		return decision
	}
	if marker := windowWording(msgLower, raw); marker != "" {
		decision.Window = true
		decision.Branch = openDesignBranchWindow
		decision.Signal = marker
		decision.RetryAt = retryAt
		return decision
	}
	if marker := shortTermWording(typeLower, codeLower, msgLower, raw); marker != "" {
		decision.Signal = marker
		return decision
	}
	return decision
}

func firstWindowCode(fields ...string) string {
	for _, marker := range []string{"model_limit_exceeded", "model_window_limit", "quota_exceeded"} {
		for _, field := range fields {
			if strings.Contains(field, marker) {
				return marker
			}
		}
	}
	return ""
}

func shortTermWording(typeLower, codeLower, msgLower, raw string) string {
	if typeLower == "rate_limit_error" || codeLower == "rate_limit_error" {
		return "rate_limit_error"
	}
	for _, marker := range []string{
		"rate_limit_error", "rate limit exceeded", "burst", "concurren", "throttl",
		"too many requests", "并发", "突发", "短时",
	} {
		if strings.Contains(raw, marker) || strings.Contains(msgLower, marker) {
			return marker
		}
	}
	return ""
}

func windowWording(msgLower, raw string) string {
	texts := []string{msgLower, raw}
	for _, text := range texts {
		for _, marker := range []string{
			"model_limit_exceeded", "model_window_limit", "quota_exceeded",
			"window_limit", "window limit", "window exhausted", "window_exhausted",
			"quota exhausted", "quota_exhausted", "quota exceeded", "quota limit",
			"usage limit", "usage_limit", "allowance exhausted", "allowance_exhausted",
			"weekly limit", "weekly_limit", "out of quota", "plan spent",
			"窗口耗尽", "额度耗尽", "配额耗尽", "窗口额度", "额度用尽", "配额用尽",
		} {
			if strings.Contains(text, marker) {
				return marker
			}
		}
		if (strings.Contains(text, "window") || strings.Contains(text, "quota") || strings.Contains(text, "allowance") ||
			strings.ContainsAny(text, "额度窗口配额")) &&
			containsAny(text, "exhaust", "exceed", "limit", "depleted", "used up", "reached", "耗尽", "用尽", "上限", "不足") {
			return "window_or_quota_wording"
		}
	}
	return ""
}

func containsAny(s string, subs ...string) bool {
	for _, sub := range subs {
		if strings.Contains(s, sub) {
			return true
		}
	}
	return false
}

func extractOpenDesignLimitFields(body []byte, now time.Time) (typ, code, message string, retryAt time.Time) {
	var top map[string]json.RawMessage
	if json.Unmarshal(body, &top) != nil || top == nil {
		return "", "", "", time.Time{}
	}
	typ = rawJSONText(top["type"])
	code = rawJSONText(top["code"])
	message = rawJSONText(top["message"])
	retryAt = parseOpenDesignRetryAtMap(top, now)
	if errRaw, ok := top["error"]; ok {
		var errObj map[string]json.RawMessage
		if json.Unmarshal(errRaw, &errObj) == nil && errObj != nil {
			if typ == "" || strings.EqualFold(strings.TrimSpace(typ), "error") {
				typ = rawJSONText(errObj["type"])
			}
			if code == "" || strings.EqualFold(strings.TrimSpace(code), "error") {
				code = rawJSONText(errObj["code"])
			}
			if message == "" {
				message = rawJSONText(errObj["message"])
			}
			if t := parseOpenDesignRetryAtMap(errObj, now); !t.IsZero() && retryAt.IsZero() {
				retryAt = t
			}
		}
	}
	return typ, code, message, retryAt
}

func rawJSONText(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	var n json.Number
	if json.Unmarshal(raw, &n) == nil {
		return n.String()
	}
	return ""
}

// parseOpenDesignRetryAtMap reads retryAt or retry_at from one JSON object as
// an RFC3339 timestamp. Only a future timestamp is valid; past, malformed or
// non-positive values leave the zero time so the default block applies.
func parseOpenDesignRetryAtMap(obj map[string]json.RawMessage, now time.Time) time.Time {
	for _, key := range []string{"retryAt", "retry_at"} {
		raw, ok := obj[key]
		if !ok {
			continue
		}
		var s string
		if json.Unmarshal(raw, &s) != nil {
			continue
		}
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		t, err := time.Parse(time.RFC3339, s)
		if err != nil {
			continue
		}
		if t.After(now) {
			return t
		}
	}
	return time.Time{}
}

// resolveOpenDesignBlockWait chooses the long-block duration for a window
// exhaustion: a valid Retry-After header first, then a valid body retryAt, else
// the configured default. Positive values are honored exactly even when
// shorter than the default.
func resolveOpenDesignBlockWait(headerWait time.Duration, headerValid bool, retryAt, now time.Time, defaultDur time.Duration) (time.Duration, string) {
	if headerValid && headerWait > 0 {
		return headerWait, "retry_after_header"
	}
	if !retryAt.IsZero() && retryAt.After(now) {
		if wait := retryAt.Sub(now); wait > 0 {
			return wait, "retry_at_body"
		}
	}
	if defaultDur <= 0 {
		defaultDur = DefaultOpenDesignBlock
	}
	return defaultDur, "default"
}

var (
	openDesignBearerRE  = regexp.MustCompile(`(?i)\bBearer\s+[A-Za-z0-9._~+/=\-]+`)
	openDesignSkTokenRE = regexp.MustCompile(`\bsk-[A-Za-z0-9._\-]+`)
)

// openDesignCredentialHeaderNames are the credential header names whose whole
// value sanitizeLimitBody replaces with [redacted]. Longer multi-word names
// come before their suffixes so the marker keeps the full header name.
var openDesignCredentialHeaderNames = []struct {
	name   string
	cookie bool
}{
	{name: "authorization"},
	{name: "x-api-key"},
	{name: "set-cookie", cookie: true},
	{name: "api-key"},
	{name: "api_key"},
	{name: "apikey"},
	{name: "cookie", cookie: true},
}

type openDesignCredentialHeaderMatch struct {
	nameLen      int
	valueStart   int
	openingQuote byte
	valueFolded  bool
	cookie       bool
	quotedName   bool
}

func isOpenDesignWordByte(b byte) bool {
	return b == '_' || (b >= '0' && b <= '9') || (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z')
}

func isOpenDesignWhitespace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\r' || b == '\n'
}

// openDesignQuotedTokenIsJSONKey reports whether the quoted token that opens at
// s[quotePos] is followed by ':', as a JSON object key is, rather than being a
// string value. A next-line match must not consume a following key as the
// value of an empty credential header.
func openDesignQuotedTokenIsJSONKey(s string, quotePos int, quote byte) bool {
	j := quotePos + 1
	closed := false
	for j < len(s) {
		c := s[j]
		if c == '\\' && j+1 < len(s) {
			j += 2
			continue
		}
		if c == quote {
			j++
			closed = true
			break
		}
		if c == '\r' || c == '\n' {
			return false
		}
		j++
	}
	if !closed {
		return false
	}
	for j < len(s) && isOpenDesignWhitespace(s[j]) {
		j++
	}
	return j < len(s) && s[j] == ':'
}

// looksLikeOpenDesignCredentialHeaderAt reports whether s[i:] starts a
// credential header name followed by ':' or '='. A leading quote is accepted
// only with its closing quote before the separator, so a quoted JSON key like
// `"Cookie":` counts while a quoted value whose text happens to start with
// `Cookie:` does not.
func looksLikeOpenDesignCredentialHeaderAt(s string, i int) bool {
	var quoted byte
	if i < len(s) && (s[i] == '"' || s[i] == '\'') {
		quoted = s[i]
		i++
	}
	if i > 0 && isOpenDesignWordByte(s[i-1]) {
		return false
	}
	for _, h := range openDesignCredentialHeaderNames {
		end := i + len(h.name)
		if end > len(s) || !strings.EqualFold(s[i:end], h.name) {
			continue
		}
		if end < len(s) && isOpenDesignWordByte(s[end]) {
			continue
		}
		j := end
		for j < len(s) && isOpenDesignWhitespace(s[j]) {
			j++
		}
		if quoted != 0 {
			if j >= len(s) || s[j] != quoted {
				continue
			}
			j++
			for j < len(s) && isOpenDesignWhitespace(s[j]) {
				j++
			}
		} else if j < len(s) && (s[j] == '"' || s[j] == '\'') {
			j++
			for j < len(s) && isOpenDesignWhitespace(s[j]) {
				j++
			}
		}
		if j < len(s) && (s[j] == ':' || s[j] == '=') {
			return true
		}
	}
	return false
}

// looksLikeOpenDesignCredentialValueLine reports whether an unindented
// next-line value looks like a folded credential continuation rather than a
// diagnostic prose line.
func looksLikeOpenDesignCredentialValueLine(s string, i int) bool {
	end := i
	for end < len(s) && s[end] != '\r' && s[end] != '\n' {
		end++
	}
	line := strings.TrimSpace(s[i:end])
	if line == "" {
		return false
	}
	lower := strings.ToLower(line)
	for _, scheme := range []string{
		"basic ", "bearer ", "digest ", "token ", "negotiate ",
		"aws4-hmac-sha256 ", "apikey ", "api-key ",
	} {
		if strings.HasPrefix(lower, scheme) {
			return true
		}
	}
	firstField := line
	if idx := strings.IndexAny(firstField, " \t;,"); idx >= 0 {
		firstField = firstField[:idx]
	}
	eq := strings.IndexByte(firstField, '=')
	return eq > 0 && eq < len(firstField)-1
}

// matchOpenDesignCredentialHeader reports whether s[i:] starts a credential
// header: a word-bounded name, an optional quote, ':' or '=', then an optional
// quote opening the value. Any whitespace, including a single line break, may
// separate those parts, so a header whose value is folded onto the next line
// and a pretty-printed JSON field whose value follows a newline are still
// matched. A blank line, a column-0 prose line or another credential header is
// not consumed as an empty header's value, and whitespace after an opening
// quote is skipped so a quoted value folded onto the next line is redacted.
// valueStart is just past the opening quote, which openingQuote records for
// value boundary handling.
func matchOpenDesignCredentialHeader(s string, i int) (openDesignCredentialHeaderMatch, bool) {
	if i > 0 && isOpenDesignWordByte(s[i-1]) {
		return openDesignCredentialHeaderMatch{}, false
	}
	for _, h := range openDesignCredentialHeaderNames {
		end := i + len(h.name)
		if end > len(s) || !strings.EqualFold(s[i:end], h.name) {
			continue
		}
		if end < len(s) && isOpenDesignWordByte(s[end]) {
			continue
		}
		j := end
		for j < len(s) && isOpenDesignWhitespace(s[j]) {
			j++
		}
		var quotedName bool
		if j < len(s) && s[j] == '"' {
			quotedName = true
			j++
		} else if j < len(s) && s[j] == '\'' {
			j++
		}
		for j < len(s) && isOpenDesignWhitespace(s[j]) {
			j++
		}
		if j >= len(s) || (s[j] != ':' && s[j] != '=') {
			return openDesignCredentialHeaderMatch{}, false
		}
		j++
		lineBreaks := 0
		lastWasCR := false
		afterBreak := -1
		for j < len(s) && isOpenDesignWhitespace(s[j]) {
			c := s[j]
			if c == '\r' {
				lineBreaks++
				afterBreak = j + 1
			} else if c == '\n' {
				if !lastWasCR {
					lineBreaks++
				}
				afterBreak = j + 1
			}
			lastWasCR = c == '\r'
			j++
		}
		if lineBreaks > 1 {
			return openDesignCredentialHeaderMatch{}, false
		}
		indented := afterBreak >= 0 && j > afterBreak
		var opening byte
		quotePos := -1
		valueFolded := false
		if j < len(s) && (s[j] == '"' || s[j] == '\'') {
			opening = s[j]
			quotePos = j
			j++
			for j < len(s) && isOpenDesignWhitespace(s[j]) {
				if s[j] == '\r' || s[j] == '\n' {
					valueFolded = true
				}
				j++
			}
		}
		if lineBreaks == 1 {
			if opening != 0 && quotePos >= 0 && openDesignQuotedTokenIsJSONKey(s, quotePos, opening) {
				return openDesignCredentialHeaderMatch{}, false
			}
			tokenStart := j
			if opening != 0 {
				tokenStart = quotePos
			}
			if looksLikeOpenDesignCredentialHeaderAt(s, tokenStart) {
				return openDesignCredentialHeaderMatch{}, false
			}
			if opening == 0 && !indented && !looksLikeOpenDesignCredentialValueLine(s, j) {
				return openDesignCredentialHeaderMatch{}, false
			}
		}
		if opening != 0 {
			if j >= len(s) || s[j] == opening {
				return openDesignCredentialHeaderMatch{}, false
			}
		} else {
			if j >= len(s) {
				return openDesignCredentialHeaderMatch{}, false
			}
			if s[j] == '}' || s[j] == ']' || s[j] == ',' || s[j] == ';' {
				k := j
				for k < len(s) && (isOpenDesignWhitespace(s[k]) || s[k] == ',' || s[k] == ';') {
					k++
				}
				if k >= len(s) || s[k] == '}' || s[k] == ']' {
					return openDesignCredentialHeaderMatch{}, false
				}
			}
		}
		return openDesignCredentialHeaderMatch{
			nameLen:      len(h.name),
			valueStart:   j,
			openingQuote: opening,
			valueFolded:  valueFolded,
			cookie:       h.cookie,
			quotedName:   quotedName,
		}, true
	}
	return openDesignCredentialHeaderMatch{}, false
}

// startsOpenDesignCredentialHeader reports whether another credential header
// follows at s[i:] after optional spaces, so an Authorization value can stop
// before the ';' that separates it from a Cookie header.
func startsOpenDesignCredentialHeader(s string, i int) bool {
	for i < len(s) && (s[i] == ' ' || s[i] == '\t') {
		i++
	}
	return looksLikeOpenDesignCredentialHeaderAt(s, i)
}

// openDesignQuotedJSONMemberOK reports whether the JSON string starting at
// s[pos] can be a following object key or array value in a malformed JSON-like
// excerpt.
func openDesignQuotedJSONMemberOK(s string, pos int) bool {
	if pos >= len(s) || s[pos] != '"' {
		return false
	}
	j := pos + 1
	closed := false
	for j < len(s) {
		c := s[j]
		if c == '\\' && j+1 < len(s) {
			j += 2
			continue
		}
		if c == '"' {
			j++
			closed = true
			break
		}
		if c == '\r' || c == '\n' {
			return false
		}
		j++
	}
	if !closed {
		return true
	}
	for j < len(s) && isOpenDesignWhitespace(s[j]) {
		j++
	}
	if j >= len(s) {
		return true
	}
	switch s[j] {
	case ':', ',', '}', ']':
		return true
	default:
		return false
	}
}

// openDesignStartsJSONValue reports whether s[pos:] begins a JSON value rather
// than an unquoted word like a Digest parameter name.
func openDesignStartsJSONValue(s string, pos int) bool {
	if pos >= len(s) {
		return false
	}
	c := s[pos]
	switch {
	case c == '"' || c == '{' || c == '[' || c == '-' || (c >= '0' && c <= '9'):
		return true
	}
	for _, lit := range []string{"true", "false", "null"} {
		if strings.HasPrefix(s[pos:], lit) {
			end := pos + len(lit)
			if end >= len(s) || !isOpenDesignWordByte(s[end]) {
				return true
			}
		}
	}
	return false
}

// openDesignJSONContinuationOK reports whether s[pos:], the text after a quote
// that may close a credential string in a malformed JSON-like excerpt, starts
// a plausible JSON continuation (closing brackets, a comma and next member, or
// another member). It keeps a quote inside an unescaped credential value from
// ending redaction early and exposing the value's tail.
func openDesignJSONContinuationOK(s string, pos int) bool {
	skip := func() {
		for pos < len(s) && isOpenDesignWhitespace(s[pos]) {
			pos++
		}
	}
	skip()
	for pos < len(s) {
		switch s[pos] {
		case '}', ']':
			pos++
			skip()
		case ',':
			pos++
			skip()
			if pos >= len(s) {
				return true
			}
			switch s[pos] {
			case '}', ']':
				pos++
				skip()
			case '"':
				return openDesignQuotedJSONMemberOK(s, pos)
			default:
				return openDesignStartsJSONValue(s, pos)
			}
		case '"':
			return openDesignQuotedJSONMemberOK(s, pos)
		default:
			return false
		}
	}
	return true
}

// openDesignJSONQuoteEndsValue reports whether the quote at s[j] closes the
// credential's JSON string in a malformed JSON-like excerpt. Only a quote
// followed by a plausible JSON continuation ends the value; a doubled or
// unescaped quote inside the credential text is skipped past.
func openDesignJSONQuoteEndsValue(s string, j int) bool {
	return openDesignJSONContinuationOK(s, j+1)
}

// openDesignPlainQuoteAtLineEnd reports whether the matching quote at s[q] can
// close a plain-text credential value: only spaces or tabs separate it from a
// line break or the end of the text. An inner quoted token (for example the
// quote after username in a Digest value) is followed by more value text, so
// it is not a closing match.
func openDesignPlainQuoteAtLineEnd(s string, q int, quote byte) bool {
	if q >= len(s) || s[q] != quote {
		return false
	}
	for k := q + 1; k < len(s); k++ {
		switch s[k] {
		case ' ', '\t':
			continue
		case '\r', '\n':
			return true
		}
		return false
	}
	return true
}

// openDesignPlainQuoteContinues reports whether a matching quote at the end of
// a line is followed by a continuation line that still belongs to the value: a
// folded Digest or Cookie value resumes with a leading ',' or ';' separator or
// with a name= parameter (indented or at column 0, with optional whitespace
// around the '=' and a value that may continue on the next line). Such a quote
// is an inner quote, not the value's closing quote.
func openDesignPlainQuoteContinues(s string, q int) bool {
	k := q + 1
	for k < len(s) && (s[k] == ' ' || s[k] == '\t') {
		k++
	}
	if k >= len(s) {
		return false
	}
	if s[k] == '\r' && k+1 < len(s) && s[k+1] == '\n' {
		k++
	}
	if s[k] != '\r' && s[k] != '\n' {
		return false
	}
	k++
	for k < len(s) && (s[k] == ' ' || s[k] == '\t') {
		k++
	}
	if k >= len(s) {
		return false
	}
	if s[k] == ',' || s[k] == ';' {
		return true
	}
	// A Digest or Cookie parameter line continues the value whether or not
	// it is indented, and RFC 7616 allows optional whitespace around '='.
	i := k
	for i < len(s) && (isOpenDesignWordByte(s[i]) || s[i] == '-' || s[i] == '.') {
		i++
	}
	if i == k {
		return false
	}
	for i < len(s) && (s[i] == ' ' || s[i] == '\t') {
		i++
	}
	if i >= len(s) || s[i] != '=' {
		return false
	}
	i++
	lineBreaks := 0
	for i < len(s) {
		switch s[i] {
		case ' ', '\t':
			i++
		case '\r', '\n':
			if lineBreaks > 0 {
				return false
			}
			lineBreaks++
			if s[i] == '\r' && i+1 < len(s) && s[i+1] == '\n' {
				i++
			}
			i++
		default:
			return true
		}
	}
	return false
}

// openDesignPlainClosingValueEnd returns the index just past a quoted plain-text
// credential value: the first matching quote in s[start:] that sits at the end
// of a line and does not start a continuation line of the value. A line-end
// quote followed by a continuation line is an inner quote, so the value keeps
// running past it; when no later acceptable line-end quote exists the value
// runs to the end of the text so a Digest parameter or Cookie pair tail cannot
// leak. ok is false when the value has no closing quote at all.
func openDesignPlainClosingValueEnd(s string, start int, quote byte) (int, bool) {
	continued := false
	for k := start; k < len(s); k++ {
		c := s[k]
		if c == '\\' && k+1 < len(s) {
			k++
			continue
		}
		if c != quote || !openDesignPlainQuoteAtLineEnd(s, k, quote) {
			continue
		}
		if openDesignPlainQuoteContinues(s, k) {
			continued = true
			continue
		}
		return k + 1, true
	}
	if continued {
		return len(s), true
	}
	return 0, false
}

// openDesignCredentialValueEnd returns the index just past a credential value
// starting at start. In a JSON body the value runs to the closing JSON string
// quote, consuming backslash escapes so `\"` and `\\` stay inside the value;
// '}' and ']' are ordinary string characters and do not end it. In a malformed
// JSON-like excerpt trustedJSON is false and a closing quote must be followed
// by a plausible JSON continuation. In a plain-text body a quoted value runs to
// its first line-end closing quote that does not start a continuation line (or
// the line end for a same-line value with no closing quote, the end of the text
// for a folded one), so inner quotes, Digest parameters and Cookie pairs never
// expose a tail while following diagnostic lines stay intact; an unquoted value
// runs to the end of the line. A non-cookie value also ends before a ';'
// followed by another credential header so the following Cookie name survives
// for its own redaction.
func openDesignCredentialValueEnd(s string, start int, cookie, inJSON bool, openingQuote byte, valueFolded, trustedJSON bool) int {
	j := start
	if inJSON {
		for j < len(s) {
			c := s[j]
			if c == '\\' && j+1 < len(s) {
				j += 2
				continue
			}
			if c == '"' {
				if trustedJSON || openDesignJSONQuoteEndsValue(s, j) {
					break
				}
				j++
				continue
			}
			if !cookie && c == ';' && startsOpenDesignCredentialHeader(s, j+1) {
				break
			}
			j++
		}
		return j
	}
	if openingQuote != 0 {
		if end, ok := openDesignPlainClosingValueEnd(s, start, openingQuote); ok {
			return end
		}
		if valueFolded {
			// A value folded onto a following line with no closing quote runs
			// to the end so its continuation cannot leak.
			return len(s)
		}
		// A same-line quoted value with no closing quote follows the plain-text
		// line boundary, keeping later diagnostic lines.
		for j < len(s) && s[j] != '\r' && s[j] != '\n' {
			j++
		}
		return j
	}
	quote := byte(0)
	for j < len(s) {
		c := s[j]
		if c == '\r' || c == '\n' {
			break
		}
		if c == '"' || c == '\'' {
			if quote == 0 {
				quote = c
			} else if quote == c {
				quote = 0
			}
			j++
			continue
		}
		if !cookie && quote == 0 && c == ';' && startsOpenDesignCredentialHeader(s, j+1) {
			break
		}
		j++
	}
	return j
}

// looksLikeJSONExcerpt reports whether s starts, after optional whitespace, as
// a JSON object or array with a JSON-looking next token. A JSON body cut to the
// log cap is no longer valid JSON but must keep JSON value boundaries so fields
// after a credential value survive instead of the plain-text rule consuming the
// rest of the line. Plain-text bracket or brace prefixes such as `[warn]`,
// `[redacted]` or `{gateway}` are not JSON excerpts.
func looksLikeJSONExcerpt(s string) bool {
	i := 0
	for i < len(s) && isOpenDesignWhitespace(s[i]) {
		i++
	}
	if i >= len(s) || (s[i] != '{' && s[i] != '[') {
		return false
	}
	opener := s[i]
	i++
	for i < len(s) && isOpenDesignWhitespace(s[i]) {
		i++
	}
	if i >= len(s) {
		return false
	}
	c := s[i]
	if opener == '{' {
		return c == '"' || c == '}'
	}
	switch {
	case c == '"' || c == '{' || c == '[' || c == ']':
		return true
	case c == '-' || (c >= '0' && c <= '9'):
		return true
	case c == 't' || c == 'f' || c == 'n':
		return true
	default:
		return false
	}
}

// isOpenDesignJSONPrefix reports whether s is a prefix of valid JSON (possibly
// cut off mid-token or mid-string at the log cap). A malformed JSON-like body
// with a syntax error before its end returns false, so its credential values
// fall back to safer boundary rules.
func isOpenDesignJSONPrefix(s string) bool {
	dec := json.NewDecoder(strings.NewReader(s))
	dec.UseNumber()
	for {
		_, err := dec.Token()
		if err == io.EOF {
			return true
		}
		if err != nil {
			return errors.Is(err, io.ErrUnexpectedEOF)
		}
	}
}

// openDesignCredentialInJSON reports whether the credential match at s[i:]
// sits in JSON text, so its value ends at a JSON string quote instead of the
// line end. Valid JSON and a truncated JSON prefix use JSON boundaries
// throughout. A malformed JSON-like excerpt only trusts a quoted JSON field
// name (preceded by a quote and followed by its closing quote before ':'), so a
// plain-text header echo after a bracket or brace prefix, or an unescaped quote
// inside a malformed JSON message, keeps the safe plain-text rule.
func openDesignCredentialInJSON(s string, i int, m openDesignCredentialHeaderMatch, validJSON, jsonPrefix, jsonExcerpt bool) bool {
	if validJSON || jsonPrefix {
		return true
	}
	if !jsonExcerpt {
		return false
	}
	return i > 0 && s[i-1] == '"' && m.quotedName
}

// redactOpenDesignCredentialHeaders replaces each complete Authorization,
// X-Api-Key/Api-Key and Cookie-style value with [redacted], keeping the header
// name, surrounding diagnostic text and following JSON fields.
func redactOpenDesignCredentialHeaders(s string) string {
	validJSON := json.Valid([]byte(s))
	jsonExcerpt := !validJSON && looksLikeJSONExcerpt(s)
	jsonPrefix := jsonExcerpt && isOpenDesignJSONPrefix(s)
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); {
		m, ok := matchOpenDesignCredentialHeader(s, i)
		if !ok {
			b.WriteByte(s[i])
			i++
			continue
		}
		inJSON := openDesignCredentialInJSON(s, i, m, validJSON, jsonPrefix, jsonExcerpt)
		end := openDesignCredentialValueEnd(s, m.valueStart, m.cookie, inJSON, m.openingQuote, m.valueFolded, inJSON && (validJSON || jsonPrefix))
		b.WriteString(s[i : i+m.nameLen])
		b.WriteString("=[redacted]")
		i = end
	}
	return b.String()
}

// sanitizeLimitBody returns a redacted, bounded excerpt of an upstream error
// body for logs. Configured provider keys and base URLs, plus credential-like
// Bearer/sk-/Authorization/Cookie values, are replaced with [redacted] while
// non-secret diagnostic text is kept.
func (e *Edge) sanitizeLimitBody(body []byte) string {
	if len(body) > openDesignLimitBodyCap {
		body = body[:openDesignLimitBodyCap]
	}
	s := string(body)
	redact := func(secret string) {
		if len(secret) >= 4 {
			s = strings.ReplaceAll(s, secret, "[redacted]")
		}
	}
	if e != nil {
		redact(e.key)
		for _, p := range e.providers {
			redact(p.key)
			if base := p.cfg.BaseURL; base != "" {
				redact(base)
				redact(strings.TrimRight(base, "/"))
			}
		}
		if e.cfg != nil {
			redact(e.cfg.Provider.BaseURL)
			redact(strings.TrimRight(e.cfg.Provider.BaseURL, "/"))
		}
	}
	s = redactOpenDesignCredentialHeaders(s)
	s = openDesignBearerRE.ReplaceAllString(s, "Bearer [redacted]")
	s = openDesignSkTokenRE.ReplaceAllString(s, "[redacted]")
	return compactErrorBody([]byte(s))
}

func logTimeOrDash(t time.Time) string {
	if t.IsZero() {
		return "-"
	}
	return t.UTC().Format(time.RFC3339)
}

// logOpenDesignLimit writes one grep-able diagnostic line with the provider,
// upstream status, decision branch, matched signal, Retry-After raw value and
// validity, sanitized truncated body, and final block/cooldown durations and
// deadlines. It never logs credentials.
func (e *Edge) logOpenDesignLimit(p *providerRuntime, status int, header http.Header, body []byte, decision openDesignLimitDecision, now time.Time, blockWait time.Duration, blockUntil time.Time, cooldownWait time.Duration, cooldownUntil time.Time) {
	rawRetryAfter := header.Get("Retry-After")
	retryState := "absent"
	if strings.TrimSpace(rawRetryAfter) != "" {
		if _, ok := parseRetryAfter(rawRetryAfter, now); ok {
			retryState = "valid"
		} else {
			retryState = "invalid"
		}
	}
	signal := decision.Signal
	if signal == "" {
		signal = "none"
	}
	retryAt := "-"
	if !decision.RetryAt.IsZero() {
		retryAt = decision.RetryAt.UTC().Format(time.RFC3339)
	}
	log.Printf("upstream: open-design limit provider=%s status=%d branch=%s signal=%s retry_after=%q retry_after_state=%s retry_at=%s body=%q block=%s block_seconds=%d blocked_until=%s cooldown=%s cooldown_seconds=%d cooldown_until=%s",
		p.cfg.Name, status, decision.Branch, signal,
		rawRetryAfter, retryState, retryAt, e.sanitizeLimitBody(body),
		blockWait.Round(time.Millisecond), int64(blockWait/time.Second), logTimeOrDash(blockUntil),
		cooldownWait.Round(time.Millisecond), int64(cooldownWait/time.Second), logTimeOrDash(cooldownUntil))
}
