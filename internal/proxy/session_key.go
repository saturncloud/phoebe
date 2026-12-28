package proxy

// CONVERSATION KEY FOR DYNAMO'S SESSION AFFINITY.
//
// Dynamo can keep a conversation on the engine that already holds its KV
// cache. It identifies the conversation by X-Dynamo-Session-ID, or by the
// headers a few coding agents send. Phoebe works out one key per request from
// what the client sent and always writes that header itself, so any OpenAI
// client gets affinity and no client controls Dynamo's table of bindings.
//
// The value only picks an engine. Two conversations with the same value share
// an engine and nothing else: cache isolation is X-Tenant-ID's job, and
// authorization, admission and billing never read the key. A request whose
// key cannot be worked out is forwarded without one and routed normally.

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"iter"
	"net/http"
	"slices"
	"strings"

	"github.com/saturncloud/phoebe/internal/identity"
)

const dynamoSessionHeader = "X-Dynamo-Session-ID"

// Each tenant gets a fixed number of session values. Dynamo refuses new
// conversations once its binding table is full, so without the limit one
// tenant sending a new id per request could lock the others out of a shared
// graph. A dedicated graph has one tenant, so its limit is higher.
const (
	sharedSessionValues    = 4096
	dedicatedSessionValues = 65536
)

// clientSessionHeaders are the client headers a conversation key is read
// from, in order of preference. A Claude Code subagent sends both its own
// agent id and the session id of its parent, so the agent id comes first.
var clientSessionHeaders = []string{
	dynamoSessionHeader,
	"X-Claude-Code-Agent-Id",
	"X-Claude-Code-Session-Id",
	"Thread-Id",    // Codex
	"X-Session-Id", // OpenCode
}

// maxInFlightPerSessionValue is how many requests with one session value this
// process sends to Dynamo at a time. Dynamo sends every request of a session
// to one engine, however busy it is. That suits a conversation, which has one
// request in flight and at most a few side calls. It does not suit an app that
// sends the same prompt_cache_key, or the same example replies, with all its
// requests: past this limit they go without a session, and Dynamo places them
// by cache and load. It is a constant because it describes conversations, not
// an install, and counts per process because an exact total is not needed.
const maxInFlightPerSessionValue = 8

// sessionKey identifies one conversation of one tenant. The source is part of
// the key, so equal text from two sources gives two keys.
type sessionKey struct {
	source string
	digest [sha256.Size]byte
}

// setDynamoSession replaces every session header on the engine-facing request
// with the one phoebe derives, or with none when the request has no key or its
// value already has maxInFlightPerSessionValue requests in flight. The caller
// has already read the body; this never reads from the wire, and never changes
// the body or the outcome of the request.
//
// The caller must call the returned function, which is never nil, when the
// response has ended. A request sent without a session is not counted.
func (s *Server) setDynamoSession(r *http.Request, routePath string, id identity.Identity) (release func()) {
	body, _ := bufferedBytes(r)
	key, ok := conversationKey(r.Header, routePath, body)
	for name := range r.Header {
		if isAgentSessionHeader(name) {
			delete(r.Header, name)
		}
	}
	if !ok {
		return func() {}
	}
	value := dynamoSessionValue(id, key)
	release, ok = s.sessionsInFlight.acquire(value, maxInFlightPerSessionValue)
	if !ok {
		return func() {}
	}
	r.Header.Set(dynamoSessionHeader, value)
	return release
}

// isAgentSessionHeader reports the headers Dynamo v1.8.0 reads session and
// agent metadata from (lib/frontend/protocols/src/agents.rs). They carry raw
// client ids, and the parent-session ones turn on Dynamo's experimental
// subagent grouping, which makes parallel subagents wait for the first.
func isAgentSessionHeader(name string) bool {
	name = strings.ToLower(name)
	switch name {
	case "x-dynamo-session-id", "x-dynamo-parent-session-id", "x-dynamo-session-final",
		"thread-id", "session-id", "x-session-id", "x-parent-session-id",
		"x-openai-subagent", "x-openai-memgen-request":
		return true
	}
	return strings.HasPrefix(name, "x-claude-code-") || strings.HasPrefix(name, "x-codex-")
}

// trustedTenant is the tenant every Dynamo value is derived from: the
// organization, or the resource when the route does not stamp one. ResourceID
// is trusted, mandatory, and unique to the authorized route, so routes with no
// organization never share one empty-org namespace.
func trustedTenant(id identity.Identity) string {
	if id.OrgID != "" {
		return id.OrgID
	}
	return "resource:" + id.ResourceID
}

// dynamoSessionValue reduces a key to one of the tenant's fixed number of
// values. The value is a hash of the trusted tenant and the slot number, so
// two tenants never share one, whatever ids their clients send. As with
// X-Tenant-ID, an unkeyed hash is enough: the client's id is not recoverable
// from a slot number, and a client that picks its own slot only moves its own
// conversations between engines.
func dynamoSessionValue(id identity.Identity, key sessionKey) string {
	values := uint64(dedicatedSessionValues)
	if id.ServingMode == identity.ServingModeShared {
		values = sharedSessionValues
	}
	tenant := trustedTenant(id)
	sum := sha256.Sum256([]byte(fmt.Sprintf("phoebe-dynamo-session-key\x00%d:%s%s\x00%s",
		len(tenant), tenant, key.source, key.digest[:])))
	slot := binary.BigEndian.Uint64(sum[:8]) % values
	return fmt.Sprintf("saturn-%x", sha256.Sum256([]byte(fmt.Sprintf("phoebe-dynamo-session\x00%d\x00%s", slot, tenant))))
}

// conversationKey picks the request's conversation key. First match wins: a
// client session header, the body's prompt_cache_key, then for chat the
// opening of the conversation (openingDigest).
func conversationKey(header http.Header, routePath string, body []byte) (sessionKey, bool) {
	for _, name := range clientSessionHeaders {
		if value := strings.TrimSpace(header.Get(name)); value != "" {
			return sessionKey{source: "header:" + name, digest: sha256.Sum256([]byte(value))}, true
		}
	}
	if !json.Valid(body) {
		return sessionKey{}, false
	}
	var cacheKey, messages []byte
	for name, value := range jsonMembers(body) {
		switch name {
		case "prompt_cache_key":
			cacheKey = value
		case "messages":
			messages = value
		}
	}
	if digest, ok := stringDigest(cacheKey); ok && len(cacheKey) > len(`""`) {
		return sessionKey{source: "prompt_cache_key", digest: digest}, true
	}
	if routePath == "/v1/chat/completions" {
		if digest, ok := openingDigest(messages); ok {
			return sessionKey{source: "messages", digest: digest}, true
		}
	}
	return sessionKey{}, false
}

// openingDigest hashes a chat's messages up to, but not including, the second
// assistant message: the prompt, the first reply, and the user or tool
// messages that answer it. On the second turn that is the whole list, and on
// every later turn it is the same prefix. ok is false when there is no
// assistant message: a first turn is routed normally.
//
// The messages after the first reply are included because a prompt may carry
// one fixed example reply; stopping there would give every conversation of
// that app the same key. With several examples the keys are still equal, which
// maxInFlightPerSessionValue covers. A client that sends one turn as several
// assistant messages does so on every later turn, so the digest then stops
// inside that turn and stays the same. A client that rewrites its second
// message later (removing a reminder it had appended, or an old tool result)
// changes the key once; the cached prefix ends at that message as well.
//
// Every later turn of a conversation must give the same digest, so it covers
// only what clients replay unchanged: each message's role and content, and
// the id, name and arguments of its tool calls. Everything else is left out,
// because a field that changes between turns loses the conversation's cache
// while a missing one at worst puts two similar conversations on one engine.
// In particular:
//   - reasoning (the reasoning and reasoning_content fields, and thinking
//     parts): many clients send it back only for the latest turns and drop it
//     from older ones, as several models' chat templates ask;
//   - cache_control: clients move it to the newest messages on every turn, and
//     turn a string content into a one-part array to hold it. So a string
//     counts the same as one text part, and the marker is ignored;
//   - null, absent and empty content, which count the same.
//
// The tool-call id is included because it separates conversations that open
// with the same prompt and the same first command.
//
// The hash is unambiguous: it is a sequence of records, each one tag byte and
// one fixed-size digest, and a message starts with its role record.
func openingDigest(messages []byte) (digest [sha256.Size]byte, ok bool) {
	h := sha256.New()
	var buf [1 + sha256.Size]byte // reused: one allocation, not one per record
	record := func(tag byte, d [sha256.Size]byte) {
		buf[0] = tag
		copy(buf[1:], d[:])
		h.Write(buf[:])
	}
	text := func(tag byte, raw []byte) {
		if d, ok := stringDigest(raw); ok && len(raw) > len(`""`) {
			record(tag, d)
		}
	}
	canonical := jsonCanonicalizer{budget: maxCanonicalValues}
	call := func(fn []byte) {
		var name, arguments []byte
		for key, value := range jsonMembers(fn) {
			switch key {
			case "name":
				name = value
			case "arguments":
				arguments = value
			}
		}
		text('n', name)
		record('a', canonical.arguments(arguments))
	}

	replied := false
	for message := range jsonElements(messages) {
		var roleRaw, content, toolCalls, functionCall []byte
		for key, value := range jsonMembers(message) {
			switch key {
			case "role":
				roleRaw = value
			case "content":
				content = value
			case "tool_calls":
				toolCalls = value
			case "function_call":
				functionCall = value
			}
		}
		role, _ := plainString(roleRaw)
		if role == "assistant" {
			if replied {
				break
			}
			replied = true
		}
		record('m', sha256.Sum256([]byte(role)))

		text('t', content)
		for part := range jsonElements(content) {
			text('t', part) // a bare string part
			var kind, partText []byte
			for key, value := range jsonMembers(part) {
				switch key {
				case "type":
					kind = value
				case "text":
					partText = value
				}
			}
			switch typ, _ := plainString(kind); {
			case typ == "thinking" || typ == "redacted_thinking" || typ == "reasoning":
			case typ == "text" || typ == "input_text" || (typ == "" && partText != nil):
				text('t', partText)
			case len(part) > 0 && part[0] == '{':
				record('p', canonical.digest(part, 0))
			}
		}
		for toolCall := range jsonElements(toolCalls) {
			var callID, fn []byte
			for key, value := range jsonMembers(toolCall) {
				switch key {
				case "id":
					callID = value
				case "function":
					fn = value
				}
			}
			text('i', callID)
			call(fn)
		}
		if len(functionCall) > 0 && functionCall[0] == '{' {
			call(functionCall)
		}

		if canonical.budget < 0 {
			return digest, false
		}
	}
	h.Sum(digest[:0])
	return digest, replied
}

const (
	// maxCanonicalValues bounds the work of canonicalizing one request's tool
	// arguments and media parts. Past it the request gets no key.
	maxCanonicalValues = 1 << 16
	// maxCanonicalDepth is how deep key order is normalized. Each level reads
	// its values again, so a deeper value is hashed as the client wrote it.
	maxCanonicalDepth = 8
)

// jsonCanonicalizer hashes JSON so that key order, whitespace and string
// escaping do not matter. budget counts down the values it may still visit
// and is negative once it ran out, which makes its digests meaningless.
type jsonCanonicalizer struct{ budget int }

// arguments hashes a tool call's arguments. OpenAI's shape is a string
// holding a JSON object, which a client that parses and re-encodes it may
// write with other spacing or key order, so its JSON is what is hashed.
func (c *jsonCanonicalizer) arguments(raw []byte) [sha256.Size]byte {
	if text, ok := plainString(raw); ok {
		if inner := bytes.TrimSpace([]byte(text)); len(inner) > 0 && inner[0] == '{' && json.Valid(inner) {
			raw = inner
		}
	}
	return c.digest(raw, 0)
}

func (c *jsonCanonicalizer) digest(raw []byte, depth int) [sha256.Size]byte {
	if c.budget--; c.budget < 0 || len(raw) == 0 {
		return [sha256.Size]byte{}
	}
	h := sha256.New()
	switch {
	case raw[0] == '"':
		d, _ := stringDigest(raw)
		h.Write([]byte{'"'})
		h.Write(d[:])
	case raw[0] == '{' && depth < maxCanonicalDepth:
		type member struct {
			key   string
			value [sha256.Size]byte
		}
		var members []member
		for key, value := range jsonMembers(raw) {
			if c.budget < 0 {
				break
			}
			if key != "cache_control" {
				members = append(members, member{key, c.digest(value, depth+1)})
			}
		}
		slices.SortStableFunc(members, func(a, b member) int { return strings.Compare(a.key, b.key) })
		h.Write([]byte{'{'})
		for _, m := range members {
			key := sha256.Sum256([]byte(m.key))
			h.Write(key[:])
			h.Write(m.value[:])
		}
	case raw[0] == '[' && depth < maxCanonicalDepth:
		h.Write([]byte{'['})
		for value := range jsonElements(raw) {
			if c.budget < 0 {
				break
			}
			d := c.digest(value, depth+1)
			h.Write(d[:])
		}
	default:
		h.Write([]byte{'='})
		h.Write(raw)
	}
	return [sha256.Size]byte(h.Sum(nil))
}

// The readers below walk JSON that json.Valid has accepted and return slices
// of it. Decoding into json.RawMessage would copy the messages once per level,
// and decoding a list would allocate for each element, on bodies of up to
// protection.maxRequestBodyBytes. A value of another type yields nothing.

// stringDigest hashes the text of a JSON string; ok is false for any other
// value. Only a string holding escapes is copied, to decode it.
func stringDigest(raw []byte) (digest [sha256.Size]byte, ok bool) {
	if len(raw) < 2 || raw[0] != '"' {
		return digest, false
	}
	inner := raw[1 : len(raw)-1]
	if bytes.IndexByte(inner, '\\') >= 0 {
		s, ok := jsonString(raw)
		return sha256.Sum256([]byte(s)), ok
	}
	return sha256.Sum256(inner), true
}

// plainString is jsonString without its allocations for the usual string
// with no escapes, since it runs for every key and role of the body.
func plainString(raw []byte) (string, bool) {
	if len(raw) < 2 || raw[0] != '"' {
		return "", false
	}
	if bytes.IndexByte(raw, '\\') >= 0 {
		return jsonString(raw)
	}
	return string(raw[1 : len(raw)-1]), true
}

// jsonElements yields the elements of a JSON array.
func jsonElements(raw []byte) iter.Seq[[]byte] {
	return func(yield func([]byte) bool) {
		if len(raw) == 0 || raw[0] != '[' {
			return
		}
		for rest := raw[1:]; ; {
			value, after, ok := cutJSONValue(rest)
			if !ok || !yield(value) {
				return
			}
			rest = after
		}
	}
}

// jsonMembers yields the keys and values of a JSON object, in order and
// including duplicates.
func jsonMembers(raw []byte) iter.Seq2[string, []byte] {
	return func(yield func(string, []byte) bool) {
		raw = bytes.TrimLeft(raw, jsonSpace)
		if len(raw) == 0 || raw[0] != '{' {
			return
		}
		for rest := raw[1:]; ; {
			rawKey, after, ok := cutJSONValue(rest)
			if !ok {
				return
			}
			value, after, ok := cutJSONValue(after)
			if !ok {
				return
			}
			key, _ := plainString(rawKey)
			if !yield(key, value) {
				return
			}
			rest = after
		}
	}
}

const jsonSpace = " \t\r\n"

// cutJSONValue returns the next value in data, after any separator, and what
// follows it. ok is false at the end of the enclosing array or object.
func cutJSONValue(data []byte) (value, rest []byte, ok bool) {
	data = bytes.TrimLeft(data, jsonSpace+",:")
	depth := 0
	for i := 0; i < len(data); {
		switch data[i] {
		case '"':
			for i++; i < len(data) && data[i] != '"'; i++ {
				if data[i] == '\\' {
					i++
				}
			}
			i++
		case '{', '[':
			depth++
			i++
		case '}', ']':
			depth--
			i++
		default:
			if depth > 0 {
				i++
				continue
			}
			if i = bytes.IndexAny(data, jsonSpace+",:]}"); i < 0 {
				i = len(data)
			}
		}
		if depth < 0 || i > len(data) {
			return nil, nil, false
		}
		if depth == 0 {
			return data[:i], data[i:], true
		}
	}
	return nil, nil, false
}
