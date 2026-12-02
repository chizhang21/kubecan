package probe

import (
	"encoding/json"
	"strings"
	"testing"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
)

func TestObjectReceiptRoundTrip(t *testing.T) {
	key := ObjectKey(strings.Repeat("&", 900), "uid")
	for _, writer := range []bool{true, false} {
		r := api.ObjectStorageResult{Key: key, Delete: "Succeeded"}
		if writer {
			r.Write, r.Read = "Succeeded", "Succeeded"
			r.VersionID, r.ETag = strings.Repeat("<", 1024), `"tag"`
		}
		old, err := json.Marshal(r)
		if err != nil || len(old) <= 4096 {
			t.Fatal("invalid regression fixture", err)
		}
		b, err := EncodeObjectReceipt(r)
		if err != nil || len(b) > 4096 {
			t.Fatal(len(b), err)
		}
		got, ok := DecodeObjectReceipt(string(b), key, writer)
		if !ok || got != r {
			t.Fatal("receipt lost its key, identity or result")
		}
		for _, bad := range []string{string(b[:len(b)-1]), string(old[len(old)-4096:])} {
			if _, ok := DecodeObjectReceipt(bad, key, writer); ok {
				t.Fatal("accepted truncated receipt")
			}
		}
		if _, ok := DecodeObjectReceipt(string(b), key+"other", writer); ok {
			t.Fatal("accepted receipt for another key")
		}
	}
}

func TestObjectReceiptSizeFallbacks(t *testing.T) {
	const key = "kubecan-uid"
	for _, r := range []api.ObjectStorageResult{
		{Key: key, Write: "Succeeded", Read: "Succeeded", Delete: "Succeeded", ETag: "etag", VersionID: strings.Repeat("x", 5000)},
		{Key: key, Write: "Succeeded", Read: "Failed", Delete: "Unknown", ETag: strings.Repeat("x", 5000), Reason: "GetObject: AccessDenied"},
		{Key: key, Delete: "Succeeded", VersionID: strings.Repeat("x", 5000)},
		{Key: key, Delete: "Failed", ETag: "etag", VersionID: "id", Reason: strings.Repeat("<", 5000)},
	} {
		b, err := EncodeObjectReceipt(r)
		if err != nil || len(b) > 4096 {
			t.Fatal(len(b), err)
		}
		got, ok := DecodeObjectReceipt(string(b), key, r.Write != "")
		if !ok || got.Key != key || got.Write != r.Write || got.Read != r.Read || got.Delete != r.Delete || got.Reason == "" {
			t.Fatalf("lost recovery outcome: %+v", got)
		}
		if r.Reason != "" && len(r.Reason) <= 256 && got.Reason != r.Reason {
			t.Fatalf("lost backend failure reason: %q", got.Reason)
		}
		if len(r.ETag)+len(r.VersionID) > 4096 {
			if got.ETag != "" || got.VersionID != "" {
				t.Fatal("partially retained oversized identity")
			}
		} else if got.ETag != r.ETag || got.VersionID != r.VersionID {
			t.Fatal("lost usable identity due to diagnostic size")
		}
	}
}

func TestObjectReceiptRejectsPartialOmittedIdentity(t *testing.T) {
	const key = "kubecan-uid"
	w := objectReceipt{KeyHash: objectKeyHash(key), Delete: "Failed", IdentityOmitted: true, Version: []byte("partial")}
	payload, err := json.Marshal(w)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := DecodeObjectReceipt(receiptPrefix+string(payload), key, false); ok {
		t.Fatal("accepted a partial delete target")
	}
}

func TestObjectReceiptRequiresWriterIdentity(t *testing.T) {
	r := api.ObjectStorageResult{Key: "kubecan-uid", Delete: "Succeeded"}
	b, err := EncodeObjectReceipt(r)
	if err != nil {
		t.Fatal(err)
	}
	for _, message := range []string{string(b), `{"key":"kubecan-uid","delete":"Succeeded"}`} {
		if _, ok := DecodeObjectReceipt(message, r.Key, true); ok {
			t.Fatal("accepted writer acknowledgement without object identity")
		}
		if _, ok := DecodeObjectReceipt(message, r.Key, false); !ok {
			t.Fatal("rejected cleanup acknowledgement")
		}
	}
}
