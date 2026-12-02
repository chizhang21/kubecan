package probe

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
)

// The kubelet reads at most 4 KiB from /dev/termination-log. The full key is
// already known to the controller. Encode opaque backend IDs losslessly as
// base64 so JSON escaping cannot multiply their size.
const objectReceiptLimit = 4096
const receiptPrefix = "s3v2:"

type objectReceipt struct {
	KeyHash string `json:"keySHA256"`
	Write   string `json:"write,omitempty"`
	Read    string `json:"read,omitempty"`
	Delete  string `json:"delete,omitempty"`
	ETag    []byte `json:"etag,omitempty"`
	Version []byte `json:"version,omitempty"`
	Reason  string `json:"reason,omitempty"`
	// An oversized identity is omitted as a pair, never truncated or used
	// as a delete target. Recovery without an identity verifies the payload.
	IdentityOmitted bool `json:"identityOmitted,omitempty"`
}

func objectKeyHash(key string) string {
	h := sha256.Sum256([]byte(key))
	return hex.EncodeToString(h[:])
}

// EncodeObjectReceipt is used by both the writer and recovery Pod. The state
// fields are fixed probe outcomes; only the diagnostic and IDs vary in size.
func EncodeObjectReceipt(r api.ObjectStorageResult) ([]byte, error) {
	reason := r.Reason
	if len(reason) > 256 {
		reason = strings.ToValidUTF8(reason[:253], "") + "..."
	}
	w := objectReceipt{KeyHash: objectKeyHash(r.Key), Write: r.Write, Read: r.Read, Delete: r.Delete,
		ETag: []byte(r.ETag), Version: []byte(r.VersionID), Reason: reason}
	encode := func() ([]byte, error) {
		b, err := json.Marshal(w)
		return append([]byte(receiptPrefix), b...), err
	}
	b, err := encode()
	if err != nil || len(b) <= objectReceiptLimit {
		return b, err
	}
	w.ETag, w.Version = nil, nil
	w.IdentityOmitted = r.ETag != "" || r.VersionID != ""
	if w.Reason == "" {
		w.Reason = "Object identity exceeded termination message limit"
	}
	b, err = encode()
	if len(b) > objectReceiptLimit {
		return nil, errors.New("invalid oversized object receipt states")
	}
	return b, err
}

// DecodeObjectReceipt binds the receipt to the expected marker before exposing
// its outcome. Old Pods reported the full key; continue to accept those receipts.
func DecodeObjectReceipt(message, key string, writer bool) (api.ObjectStorageResult, bool) {
	var r api.ObjectStorageResult
	var omitted bool
	if payload, ok := strings.CutPrefix(message, receiptPrefix); ok {
		var w objectReceipt
		if json.Unmarshal([]byte(payload), &w) != nil || w.KeyHash != objectKeyHash(key) ||
			(w.IdentityOmitted && (len(w.ETag) != 0 || len(w.Version) != 0)) {
			return r, false
		}
		r = api.ObjectStorageResult{Key: key, Write: w.Write, Read: w.Read, Delete: w.Delete,
			ETag: string(w.ETag), VersionID: string(w.Version), Reason: w.Reason}
		omitted = w.IdentityOmitted
	} else if json.Unmarshal([]byte(message), &r) != nil || r.Key != key {
		return api.ObjectStorageResult{}, false
	}
	if writer && r.Delete == "Succeeded" && r.ETag == "" && r.VersionID == "" && !omitted {
		return api.ObjectStorageResult{}, false
	}
	return r, true
}
