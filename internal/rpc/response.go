package rpc

import (
	"bytes"
	"encoding"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync"
	"unicode/utf8"
)

var errResponseTooLarge = errors.New(errMsgResponseTooLarge)

// encoding/json buffers one entire Encode argument before calling Write. Walk
// RPC containers one field/element at a time so a trace can be cut off without
// serializing the rest. Keep the standard encoder for scalar and custom types.
type responseWriter struct {
	buf   bytes.Buffer
	limit int
	enc   *json.Encoder
}

func marshalResponse(result any, limit int) (json.RawMessage, error) {
	if limit < 0 {
		return json.Marshal(result)
	}
	w := &responseWriter{limit: limit}
	w.enc = json.NewEncoder(w)
	if err := w.value(reflect.ValueOf(result), 0); err != nil {
		return nil, err
	}
	return w.buf.Bytes(), nil
}

// Write receives one Encoder.Encode value including its delimiter newline.
func (w *responseWriter) Write(p []byte) (int, error) {
	b := bytes.TrimSuffix(p, []byte{'\n'})
	if len(b) > w.limit-w.buf.Len() {
		return 0, errResponseTooLarge
	}
	w.buf.Write(b)
	return len(p), nil
}

func (w *responseWriter) punct(b byte) error {
	if w.buf.Len() >= w.limit {
		return errResponseTooLarge
	}
	return w.buf.WriteByte(b)
}

func jsonCustom(t reflect.Type) bool {
	return t.Implements(reflect.TypeFor[json.Marshaler]()) || t.Implements(reflect.TypeFor[encoding.TextMarshaler]())
}

func (w *responseWriter) value(v reflect.Value, depth int) error {
	if depth > 10000 {
		return errors.New("excessive JSON nesting or cyclic value")
	}
	if w.buf.Len() >= w.limit {
		return errResponseTooLarge
	}
	if !v.IsValid() {
		return w.enc.Encode(nil)
	}
	t := v.Type()
	if v.CanAddr() && jsonCustom(v.Addr().Type()) {
		return w.enc.Encode(v.Addr().Interface())
	}
	if jsonCustom(t) {
		return w.enc.Encode(v.Interface())
	}
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		return w.value(v.Elem(), depth+1)
	case reflect.String:
		if t == reflect.TypeFor[json.Number]() {
			break
		}
		return w.string(v.String())
	case reflect.Slice:
		if v.IsNil() {
			return w.enc.Encode(nil)
		}
		if t.Elem().Kind() == reflect.Uint8 && !jsonCustom(reflect.PointerTo(t.Elem())) {
			if v.Len() > w.limit-w.buf.Len() {
				return errResponseTooLarge
			}
			break
		}
		fallthrough
	case reflect.Array:
		if err := w.punct('['); err != nil {
			return err
		}
		for i := 0; i < v.Len(); i++ {
			if i > 0 {
				if err := w.punct(','); err != nil {
					return err
				}
			}
			if err := w.value(v.Index(i), depth+1); err != nil {
				return err
			}
		}
		return w.punct(']')
	case reflect.Map:
		if v.IsNil() {
			return w.enc.Encode(nil)
		}
		if t.Key().Kind() != reflect.String {
			break
		}
		// At least four bytes per key/value. Avoid allocating an impossible key list.
		if v.Len() > (w.limit-w.buf.Len())/4 {
			return errResponseTooLarge
		}
		keys := v.MapKeys()
		slices.SortFunc(keys, func(a, b reflect.Value) int { return strings.Compare(a.String(), b.String()) })
		if err := w.punct('{'); err != nil {
			return err
		}
		for i, k := range keys {
			if err := w.field(i > 0, k.String(), v.MapIndex(k), depth); err != nil {
				return err
			}
		}
		return w.punct('}')
	case reflect.Struct:
		// Leave embedding, conflicting field names and nonstandard options to
		// encoding/json. RPC result structs use simple tags and omitempty.
		fields := responseFields(t)
		if fields == nil {
			break
		}
		if err := w.punct('{'); err != nil {
			return err
		}
		comma := false
		for _, f := range fields {
			elem := v.Field(f.index)
			if f.omit && emptyJSONValue(elem) {
				continue
			}
			if err := w.field(comma, f.name, elem, depth); err != nil {
				return err
			}
			comma = true
		}
		return w.punct('}')
	}
	return w.enc.Encode(v.Interface())
}

func (w *responseWriter) field(comma bool, name string, v reflect.Value, depth int) error {
	if comma {
		if err := w.punct(','); err != nil {
			return err
		}
	}
	if err := w.string(name); err != nil {
		return err
	}
	if err := w.punct(':'); err != nil {
		return err
	}
	return w.value(v, depth+1)
}

// Split large strings at UTF-8 boundaries to bound escaping scratch space.
func (w *responseWriter) string(s string) error {
	if len(s) > w.limit-w.buf.Len()-2 {
		return errResponseTooLarge
	}
	const chunk = 8192
	if len(s) <= chunk {
		return w.enc.Encode(s)
	}
	if err := w.punct('"'); err != nil {
		return err
	}
	for len(s) > 0 {
		n := min(len(s), chunk)
		if n < len(s) {
			for n > chunk-utf8.UTFMax && !utf8.RuneStart(s[n]) {
				n--
			}
		}
		b, err := json.Marshal(s[:n])
		if err != nil {
			return err
		}
		if _, err = w.Write(b[1 : len(b)-1]); err != nil {
			return err
		}
		s = s[n:]
	}
	return w.punct('"')
}

type responseField struct {
	index int
	name  string
	omit  bool
}

var responseFieldCache sync.Map

func responseFields(t reflect.Type) []responseField {
	if cached, ok := responseFieldCache.Load(t); ok {
		return cached.([]responseField)
	}
	fields := make([]responseField, 0, t.NumField())
	seen := make(map[string]bool)
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if f.Anonymous {
			return nil
		}
		if !f.IsExported() {
			continue
		}
		tag := f.Tag.Get("json")
		if tag == "-" {
			continue
		}
		name, opt, _ := strings.Cut(tag, ",")
		if name == "" {
			name = f.Name
		}
		if seen[name] || (opt != "" && opt != "omitempty") {
			return nil
		}
		seen[name] = true
		fields = append(fields, responseField{i, name, opt == "omitempty"})
	}
	responseFieldCache.Store(t, fields)
	return fields
}

func emptyJSONValue(v reflect.Value) bool {
	switch v.Kind() {
	case reflect.Array, reflect.Slice, reflect.Map, reflect.String:
		return v.Len() == 0
	case reflect.Struct:
		return false
	}
	return v.IsZero()
}
