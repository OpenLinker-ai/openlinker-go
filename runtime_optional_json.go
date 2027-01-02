package openlinker

import (
	"bytes"
	"encoding/json"
	"io"
	"unicode/utf8"
)

func runtimeUniqueJSON(raw []byte) error {
	if !utf8.Valid(raw) {
		return ErrRuntimeProtocolMismatch
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := runtimeJSONValue(decoder); err != nil {
		return err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return ErrRuntimeProtocolMismatch
	}
	return nil
}

func runtimeJSONValue(decoder *json.Decoder) error {
	tok, err := decoder.Token()
	if err != nil {
		return ErrRuntimeProtocolMismatch
	}
	delimiter, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	var keys map[string]struct{}
	if delimiter == '{' {
		keys = make(map[string]struct{})
	} else if delimiter != '[' {
		return ErrRuntimeProtocolMismatch
	}
	for decoder.More() {
		if keys != nil {
			next, err := decoder.Token()
			key, ok := next.(string)
			if err != nil || !ok {
				return ErrRuntimeProtocolMismatch
			}
			if _, duplicate := keys[key]; duplicate {
				return ErrRuntimeProtocolMismatch
			}
			keys[key] = struct{}{}
		}
		if err := runtimeJSONValue(decoder); err != nil {
			return err
		}
	}
	if _, err := decoder.Token(); err != nil {
		return ErrRuntimeProtocolMismatch
	}
	return nil
}

func runtimeExactFields(raw []byte, required []string, optional ...string) bool {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || fields == nil {
		return false
	}
	for _, key := range required {
		if value, present := fields[key]; !present || bytes.Equal(value, []byte("null")) {
			return false
		}
		delete(fields, key)
	}
	for _, key := range optional {
		if value, present := fields[key]; present && bytes.Equal(value, []byte("null")) {
			return false
		}
		delete(fields, key)
	}
	return len(fields) == 0
}

func runtimeRestoreAuthority(raw []byte, metadata map[string]any) error {
	authority, ok := metadata[runtimeAuthorityMetadataKey].(map[string]any)
	if !ok {
		return nil
	}
	_, fresh := authority["fresh_session"]
	_, batch := authority["delegation_batch"]
	if !fresh && !batch {
		return nil
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return ErrRuntimeProtocolMismatch
	}
	decoder := json.NewDecoder(bytes.NewReader(fields[runtimeAuthorityMetadataKey]))
	decoder.UseNumber()
	var exact map[string]any
	if decoder.Decode(&exact) != nil || exact == nil {
		return ErrRuntimeProtocolMismatch
	}
	metadata[runtimeAuthorityMetadataKey] = exact
	return nil
}

func runtimeDecodeAssignmentMetadata(raw []byte, metadata *RuntimeJSONMap) error {
	if err := json.Unmarshal(raw, metadata); err != nil {
		return err
	}
	return runtimeRestoreAuthority(raw, *metadata)
}

func runtimeValidateDecodedFields(raw []byte, out any) error {
	switch value := out.(type) {
	case *RuntimeRunAssignedPayload:
		if _, ok := value.Metadata[runtimeAuthorityMetadataKey]; !ok {
			return nil
		}
		var fields map[string]json.RawMessage
		if json.Unmarshal(raw, &fields) != nil {
			return ErrRuntimeProtocolMismatch
		}
		return runtimeRestoreAuthority(fields["metadata"], value.Metadata)
	case *RuntimeErrorBody:
		if value.Code == "JOIN_PENDING" && !runtimeExactFields(raw, []string{"code", "message", "retryable", "result_id", "retry_after_ms", "check_by"}) {
			return ErrRuntimeProtocolMismatch
		}
	case *RuntimeErrorEnvelope:
		if value.Error.Code == "JOIN_PENDING" {
			var fields map[string]json.RawMessage
			if json.Unmarshal(raw, &fields) != nil || len(fields) != 1 {
				return ErrRuntimeProtocolMismatch
			}
			return runtimeValidateDecodedFields(fields["error"], &value.Error)
		}
	}
	return nil
}
