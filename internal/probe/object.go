package probe

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/minio/minio-go/v7/pkg/s3utils"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
)

// validateObjectTarget uses the same bucket rules as PUT and version listing.
func validateObjectTarget(bucket, key string) string {
	if len(key) > 1024 {
		return "Object key exceeds 1024 bytes"
	}
	if err := s3utils.CheckValidBucketName(bucket); err != nil {
		return "InvalidBucketName: " + err.Error()
	}
	return ""
}

func ObjectKey(prefix, uid string) string {
	if prefix != "" {
		return strings.TrimRight(prefix, "/") + "/kubecan-" + uid
	}
	return "kubecan-" + uid
}

func ObjectProbe(ctx context.Context, spec api.ObjectStorageCheck, uid, subject string, cleanup bool, evidence api.ObjectStorageResult) api.ObjectStorageResult {
	evidence.Key = ObjectKey(spec.Prefix, uid)
	if why := validateObjectTarget(spec.Bucket, evidence.Key); why != "" {
		if !cleanup {
			evidence.Write, evidence.Delete, evidence.Reason = "Failed", "NotNeeded", why
			return evidence
		}
		if !legacyBucketName.MatchString(spec.Bucket) || len(evidence.Key) > 1024 {
			evidence.Delete, evidence.Reason = "Unknown", why
			return evidence
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	h := &http.Client{
		Timeout:       objectRequestTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	store, err := objectClient(ctx, spec, subject, h)
	if err != nil {
		evidence.Reason = err.Error()
		if cleanup {
			evidence.Delete = "Failed"
		} else {
			evidence.Write = "Failed"
			evidence.Delete = "NotNeeded"
		}
		return evidence
	}
	return checkObject(ctx, store, spec.Bucket, uid, cleanup, evidence)
}

// A lost PUT response may hide behind a newer version or a delete marker.
// Verify every matching version of the exact key. Adjacent keys and unrelated
// versions are left alone.
func recoverMarker(ctx context.Context, store *s3Bucket, bucket string, r api.ObjectStorageResult, marker []byte) api.ObjectStorageResult {
	var keyMarker, versionMarker string
	r.Delete = "Unknown"
	for {
		page, err := store.versionPage(ctx, bucket, r.Key, keyMarker, versionMarker)
		if err != nil {
			if objectError(err) == "NoSuchBucket" {
				r.Delete = "Succeeded"
				r.Reason = ""
				return r
			}
			r.Reason = "ListObjectVersions: " + objectError(err)
			return r
		}
		for _, v := range page.Versions {
			if v.Key != r.Key {
				continue
			}
			candidate := r
			candidate.ETag, candidate.VersionID = v.ETag, v.VersionID
			if candidate.VersionID == "" || candidate.ETag == "" {
				r.Reason = "Missing version identity"
				return r
			}
			isMarker, err := store.readMarker(ctx, bucket, candidate, marker)
			if err != nil {
				code := objectError(err)
				if code == "NoSuchVersion" || code == "NoSuchKey" {
					continue
				}
				r.Reason = "GetObjectVersion: " + code
				return r
			}
			if !isMarker {
				continue
			}
			r.ETag, r.VersionID = candidate.ETag, candidate.VersionID
			if err := store.deleteMarker(ctx, bucket, candidate); err != nil && objectError(err) != "NoSuchVersion" {
				r.Delete = "Failed"
				r.Reason = "DeleteObjectVersion: " + objectError(err)
				return r
			}
		}
		if !page.IsTruncated {
			break
		}
		if page.NextKeyMarker == "" || (keyMarker == page.NextKeyMarker && versionMarker == page.NextVersionIDMarker) {
			r.Reason = "Incomplete version listing"
			return r
		}
		keyMarker, versionMarker = page.NextKeyMarker, page.NextVersionIDMarker
	}
	r.Delete = "Succeeded"
	r.Reason = ""
	return r
}

func checkObject(ctx context.Context, store *s3Bucket, bucket, uid string, cleanup bool, r api.ObjectStorageResult) api.ObjectStorageResult {
	marker := []byte("kubecan:" + uid + "\n")
	if cleanup && nullVersion(r.VersionID) {
		if r.ETag == "" {
			return recoverMarker(ctx, store, bucket, r, marker)
		}
		// A bucket can gain versioning between the PUT and recovery.
		target := r
		target.VersionID = "null"
		ok, err := store.readMarker(ctx, bucket, target, marker)
		if err != nil {
			code := objectError(err)
			if objectAbsent(code) {
				r.Delete = "Succeeded"
				return r
			}
			if code != "PreconditionFailed" {
				r.Delete, r.Reason = "Unknown", "GetObject: "+code
				return r
			}
		}
		if !ok || err != nil {
			return recoverMarker(ctx, store, bucket, r, marker)
		}
	}
	if !cleanup {
		// The controller releases only this writer UID. A lost PUT response is
		// recovered by reading versions; retrying a write could create another.
		put, err := store.putMarker(ctx, bucket, r.Key, marker)
		if err != nil {
			code := objectError(err)
			r.Write, r.Reason = "Failed", "PutObject: "+code
			if rejectedObjectWrite(err) {
				r.Delete = "NotNeeded"
			} else {
				r.Write, r.Delete = "Unknown", "Unknown"
			}
			return r
		}
		r.Write = "Succeeded"
		r.ETag, r.VersionID = quotedETag(put.ETag), put.VersionID
		if r.ETag == "" && nullVersion(r.VersionID) {
			r.Delete = "Unknown"
			r.Reason = "PUT returned no object identity"
			return r
		}
		ok, err := store.readMarker(ctx, bucket, r, marker)
		switch {
		case err != nil:
			r.Read, r.Reason = "Failed", "GetObject: "+objectError(err)
		case !ok:
			r.Read, r.Reason = "Failed", "Object marker content differs"
		default:
			r.Read = "Succeeded"
		}
		if nullVersion(r.VersionID) && r.Read != "Succeeded" {
			r.Delete = "Unknown"
			return r
		}
	}
	deleteCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
	defer cancel()
	err := store.deleteMarker(deleteCtx, bucket, r)
	if err != nil {
		code := objectError(err)
		if cleanup && code == "PreconditionFailed" {
			return recoverMarker(deleteCtx, store, bucket, r, marker)
		}
		if objectAbsent(code) {
			if !cleanup {
				r.Delete = "Absent"
				r.Reason = "DeleteObject: " + code
				return r
			}
		} else {
			r.Delete = "Failed"
			r.Reason = strings.TrimSpace(r.Reason + " DeleteObject: " + code)
			return r
		}
	}
	r.Delete = "Succeeded"
	return r
}

func objectAbsent(code string) bool {
	return code == "NoSuchKey" || code == "NoSuchVersion" || code == "NoSuchBucket"
}

func nullVersion(id string) bool {
	return id == "" || id == "null"
}
