package probe

import (
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
)

type objectTransport func(*http.Request) (*http.Response, error)

func (f objectTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func s3Response(status int, code string) *http.Response {
	w := httptest.NewRecorder()
	w.WriteHeader(status)
	if code != "" {
		fmt.Fprintf(w, "<Error><Code>%s</Code><Message>private diagnostic</Message></Error>", code)
	}
	return w.Result()
}

func testBucket(t *testing.T, s3 objectTransport) *s3Bucket {
	t.Helper()
	return testNamedBucket(t, "bucket", s3)
}

func testNamedBucket(t *testing.T, bucket string, s3 objectTransport) *s3Bucket {
	t.Helper()
	const subject = "system:serviceaccount:team:agent"
	token := "header." + base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"`+subject+`"}`)) + ".sig"
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte(token), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", tokenFile)
	t.Setenv("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/fixture")
	t.Setenv("AWS_ENDPOINT_URL_STS", "https://sts.example.test")
	h := &http.Client{Transport: objectTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Scheme != "https" {
			t.Fatalf("unexpected scheme %s", r.URL.Scheme)
		}
		if r.URL.Host == "sts.example.test" {
			if r.Method != "POST" || r.FormValue("Action") != "AssumeRoleWithWebIdentity" || r.FormValue("WebIdentityToken") != token || r.FormValue("RoleArn") != os.Getenv("AWS_ROLE_ARN") || r.FormValue("RoleSessionName") == "" {
				t.Fatal("unexpected STS request")
			}
			w := httptest.NewRecorder()
			fmt.Fprintf(w, `<AssumeRoleWithWebIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleWithWebIdentityResult><Credentials><AccessKeyId>fixture</AccessKeyId><SecretAccessKey>local-fixture</SecretAccessKey><SessionToken>session</SessionToken><Expiration>%s</Expiration></Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>`, time.Now().Add(time.Hour).UTC().Format(time.RFC3339))
			return w.Result(), nil
		}
		if r.URL.Host != "s3.example.test" {
			t.Fatalf("unexpected host %s", r.URL.Host)
		}
		if r.URL.Query().Get("X-Amz-Signature") != "" {
			if r.URL.Query().Get("X-Amz-Security-Token") != "session" {
				t.Fatal("missing session token in signature")
			}
		} else if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential=fixture/") || r.Header.Get("X-Amz-Security-Token") != "session" {
			t.Fatal("request did not use the STS session")
		}
		return s3(r)
	})}
	store, err := objectClient(t.Context(), api.ObjectStorageCheck{Bucket: bucket, Endpoint: "https://s3.example.test/", Region: "us-east-1"}, subject, h)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func objectRead(data string, tag string) *http.Response {
	w := httptest.NewRecorder()
	w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
	w.Header().Set("Content-Length", fmt.Sprint(len(data)))
	w.Header().Set("ETag", tag)
	io.WriteString(w, data)
	return w.Result()
}

func checkSignedDelete(t *testing.T, r *http.Request, version, tag string) {
	t.Helper()
	if r.Method != "DELETE" || r.URL.Query().Get("versionId") != version || r.Header.Get("If-Match") != tag || !slices.Contains(strings.Split(r.URL.Query().Get("X-Amz-SignedHeaders"), ";"), "if-match") {
		t.Fatalf("incorrect conditional delete: version %q, If-Match %q, signed headers %q", r.URL.Query().Get("versionId"), r.Header.Get("If-Match"), r.URL.Query().Get("X-Amz-SignedHeaders"))
	}
}

func TestObjectMarkerRoundTrip(t *testing.T) {
	for _, version := range []string{"", "v7"} {
		t.Run("version="+version, func(t *testing.T) {
			const key = "prefix with space/嵌套/kubecan-uid"
			var calls []string
			store := testBucket(t, func(r *http.Request) (*http.Response, error) {
				calls = append(calls, r.Method)
				if r.URL.Path != "/bucket/"+key {
					t.Fatal(r.URL.Path)
				}
				switch r.Method {
				case "PUT":
					body, err := io.ReadAll(r.Body)
					if err != nil || string(body) != "kubecan:uid\n" || r.Header.Get("If-None-Match") != "*" {
						t.Fatal("wrong conditional PUT", err, string(body))
					}
					resp := s3Response(200, "")
					resp.Header.Set("ETag", `"identity"`)
					resp.Header.Set("X-Amz-Version-Id", version)
					return resp, nil
				case "GET":
					if r.Header.Get("If-Match") != `"identity"` || r.URL.Query().Get("versionId") != version {
						t.Fatal("read lost object identity")
					}
					return objectRead("kubecan:uid\n", `"identity"`), nil
				case "DELETE":
					want := version
					if want == "" {
						want = "null"
					}
					checkSignedDelete(t, r, want, `"identity"`)
					return s3Response(204, ""), nil
				default:
					t.Fatalf("unexpected %s", r.Method)
					return nil, nil
				}
			})
			got := checkObject(t.Context(), store, "bucket", "uid", false, api.ObjectStorageResult{Key: key})
			if got.Write != "Succeeded" || got.Read != "Succeeded" || got.Delete != "Succeeded" || got.VersionID != version || got.ETag != `"identity"` || !slices.Equal(calls, []string{"PUT", "GET", "DELETE"}) {
				t.Fatal(got, calls)
			}
		})
	}
}

func TestObjectProbeWriteOutcomes(t *testing.T) {
	for _, tc := range []struct {
		name         string
		status       int
		code         string
		transportErr error
		write, del   string
	}{
		{"already present", 412, "PreconditionFailed", nil, "Failed", "NotNeeded"},
		{"conditional conflict", 409, "ConditionalRequestConflict", nil, "Failed", "NotNeeded"},
		{"denied", 403, "AccessDenied", nil, "Failed", "NotNeeded"},
		{"expired credentials", 403, "ExpiredToken", nil, "Failed", "NotNeeded"},
		{"invalid signature", 400, "AuthorizationHeaderMalformed", nil, "Failed", "NotNeeded"},
		{"dial failure", 0, "", &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}, "Failed", "NotNeeded"},
		{"lost response", 0, "", io.ErrUnexpectedEOF, "Unknown", "Unknown"},
		{"backend error", 503, "SlowDown", nil, "Unknown", "Unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			store := testBucket(t, func(r *http.Request) (*http.Response, error) {
				calls++
				if r.Method != "PUT" {
					t.Fatalf("unexpected %s", r.Method)
				}
				if tc.transportErr != nil {
					return nil, tc.transportErr
				}
				return s3Response(tc.status, tc.code), nil
			})
			got := checkObject(t.Context(), store, "bucket", "uid", false, api.ObjectStorageResult{Key: "kubecan-uid"})
			if got.Write != tc.write || got.Delete != tc.del || calls != 1 || strings.Contains(got.Reason, "private diagnostic") {
				t.Fatal(got, calls)
			}
		})
	}
}

func TestObjectReadAndDeleteErrors(t *testing.T) {
	for _, tc := range []struct{ readCode, deleteCode, read, del string }{
		{"AccessDenied", "", "Failed", "Unknown"}, {"", "AccessDenied", "Succeeded", "Failed"}, {"", "NoSuchVersion", "Succeeded", "Absent"},
	} {
		t.Run(tc.readCode+tc.deleteCode, func(t *testing.T) {
			store := testBucket(t, func(r *http.Request) (*http.Response, error) {
				switch r.Method {
				case "PUT":
					resp := s3Response(200, "")
					resp.Header.Set("ETag", `"marker"`)
					return resp, nil
				case "GET":
					if tc.readCode != "" {
						return s3Response(403, tc.readCode), nil
					}
					return objectRead("kubecan:uid\n", `"marker"`), nil
				case "DELETE":
					checkSignedDelete(t, r, "null", `"marker"`)
					if tc.deleteCode != "" {
						return s3Response(403, tc.deleteCode), nil
					}
					return s3Response(204, ""), nil
				default:
					t.Fatalf("unexpected %s", r.Method)
					return nil, nil
				}
			})
			got := checkObject(t.Context(), store, "bucket", "uid", false, api.ObjectStorageResult{Key: "kubecan-uid"})
			if got.Write != "Succeeded" || got.Read != tc.read || got.Delete != tc.del {
				t.Fatal(got)
			}
		})
	}
}

func TestLostWriteResponseBehindForeignVersionAndDeleteMarker(t *testing.T) {
	const key = "prefix/kubecan-uid"
	var calls []string
	store := testBucket(t, func(r *http.Request) (*http.Response, error) {
		q := r.URL.Query()
		if q.Has("versions") {
			if q.Get("prefix") != key || r.Method != "GET" {
				t.Fatal("incorrect version listing")
			}
			w := httptest.NewRecorder()
			if !q.Has("key-marker") {
				calls = append(calls, "page1")
				fmt.Fprintf(w, `<ListVersionsResult><IsTruncated>true</IsTruncated><NextKeyMarker>%s</NextKeyMarker><NextVersionIdMarker>foreign</NextVersionIdMarker><Version><Key>%s-adjacent</Key></Version><DeleteMarker><Key>%s</Key><VersionId>tombstone</VersionId></DeleteMarker><Version><Key>%s</Key><VersionId>foreign</VersionId><ETag>"f"</ETag></Version></ListVersionsResult>`, key, key, key, key)
			} else {
				if q.Get("key-marker") != key || q.Get("version-id-marker") != "foreign" {
					t.Fatal("incorrect listing cursor")
				}
				calls = append(calls, "page2")
				fmt.Fprintf(w, `<ListVersionsResult><Version><Key>%s</Key><VersionId>ours</VersionId><ETag>"m"</ETag></Version></ListVersionsResult>`, key)
			}
			return w.Result(), nil
		}
		version := q.Get("versionId")
		calls = append(calls, r.Method+" "+version)
		switch {
		case r.Method == "GET" && version == "null" && r.Header.Get("If-Match") == `"old"`:
			return s3Response(412, "PreconditionFailed"), nil
		case r.Method == "GET" && version == "foreign" && r.Header.Get("If-Match") == `"f"`:
			return objectRead("other contents", `"f"`), nil
		case r.Method == "GET" && version == "ours" && r.Header.Get("If-Match") == `"m"`:
			return objectRead("kubecan:uid\n", `"m"`), nil
		case r.Method == "DELETE" && version == "ours":
			checkSignedDelete(t, r, "ours", `"m"`)
			return s3Response(204, ""), nil
		default:
			t.Fatalf("unexpected %s %q", r.Method, version)
			return nil, nil
		}
	})
	for _, prior := range []string{"", `"old"`} {
		calls = nil
		got := checkObject(t.Context(), store, "bucket", "uid", true, api.ObjectStorageResult{Key: key, ETag: prior})
		want := []string{"page1", "GET foreign", "page2", "GET ours", "DELETE ours"}
		if prior != "" {
			want = append([]string{"GET null"}, want...)
		}
		if got.Delete != "Succeeded" || !slices.Equal(calls, want) {
			t.Fatal(got, calls)
		}
	}
}

func TestObjectCleanupRechecksNullVersion(t *testing.T) {
	const key = "kubecan-uid"
	for _, overwritten := range []bool{false, true} {
		t.Run(fmt.Sprintf("overwritten=%t", overwritten), func(t *testing.T) {
			var calls []string
			store := testBucket(t, func(r *http.Request) (*http.Response, error) {
				calls = append(calls, r.Method)
				switch {
				case r.URL.Query().Has("versions"):
					w := httptest.NewRecorder()
					fmt.Fprint(w, `<ListVersionsResult><Version><Key>kubecan-uid</Key><ETag>"new"</ETag><VersionId>null</VersionId></Version></ListVersionsResult>`)
					return w.Result(), nil
				case r.Method == "GET" && r.URL.Query().Get("versionId") == "null":
					if overwritten {
						// This backend ignores If-Match and returns the replacement.
						return objectRead("foreign", `"new"`), nil
					}
					return objectRead("kubecan:uid\n", `"old"`), nil
				case r.Method == "DELETE" && !overwritten:
					checkSignedDelete(t, r, "null", `"old"`)
					return s3Response(204, ""), nil
				default:
					t.Fatalf("unexpected %s", r.Method)
					return nil, nil
				}
			})
			got := checkObject(t.Context(), store, "bucket", "uid", true, api.ObjectStorageResult{Key: key, ETag: `"old"`})
			want := []string{"GET", "DELETE"}
			if overwritten {
				want = []string{"GET", "GET", "GET"}
			}
			if got.Delete != "Succeeded" || !slices.Equal(calls, want) {
				t.Fatal(got, calls)
			}
		})
	}
}

func TestEmptyAndIncompleteVersionListings(t *testing.T) {
	for _, truncated := range []bool{false, true} {
		store := testBucket(t, func(r *http.Request) (*http.Response, error) {
			if !r.URL.Query().Has("versions") {
				t.Fatal(r.Method)
			}
			w := httptest.NewRecorder()
			fmt.Fprintf(w, "<ListVersionsResult><IsTruncated>%t</IsTruncated></ListVersionsResult>", truncated)
			return w.Result(), nil
		})
		got := checkObject(t.Context(), store, "bucket", "uid", true, api.ObjectStorageResult{Key: "kubecan-uid"})
		if (got.Delete == "Succeeded") == truncated || (truncated && got.Reason != "Incomplete version listing") {
			t.Fatal(got)
		}
	}
}
func TestObjectStorageDoesNotUseAmbientCredentials(t *testing.T) {
	t.Setenv("AWS_ROLE_ARN", "")
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", "")
	t.Setenv("AWS_ACCESS_KEY_ID", "fixture")
	r := ObjectProbe(t.Context(), api.ObjectStorageCheck{Bucket: "bucket", Prefix: "sandbox/"}, "abc", "system:serviceaccount:ns:sa", false, api.ObjectStorageResult{})
	if r.Reason != "WorkloadIdentityMissing" || r.Delete != "NotNeeded" || r.Key != "sandbox/kubecan-abc" {
		t.Fatal(r)
	}
}

func TestObjectKeyByteLimitAndTokenSubject(t *testing.T) {
	r := ObjectProbe(t.Context(), api.ObjectStorageCheck{Prefix: strings.Repeat("字", 400)}, "uid", "system:serviceaccount:ns:sa", false, api.ObjectStorageResult{})
	if r.Delete != "NotNeeded" || r.Reason != "Object key exceeds 1024 bytes" {
		t.Fatal(r)
	}
	p := filepath.Join(t.TempDir(), "token")
	payload := base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"system:serviceaccount:ns:other"}`))
	if err := os.WriteFile(p, []byte("header."+payload+".sig"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := (serviceAccountToken{p, "system:serviceaccount:ns:sa"}).webIdentity(); !errors.Is(err, errIdentityMismatch) {
		t.Fatal(err)
	}
}

func TestInvalidBucketStopsBeforeIdentityOrIO(t *testing.T) {
	t.Setenv("AWS_ROLE_ARN", "")
	for _, bucket := range []string{"a..b", "a-.b", "1.2.3.4"} {
		r := ObjectProbe(t.Context(), api.ObjectStorageCheck{Bucket: bucket}, "uid", "subject", false, api.ObjectStorageResult{})
		if r.Write != "Failed" || r.Delete != "NotNeeded" || !strings.Contains(r.Reason, "InvalidBucketName") {
			t.Fatal(r)
		}
		// Local rejection is not proof that a previous client never wrote an object.
		r = ObjectProbe(t.Context(), api.ObjectStorageCheck{Bucket: bucket}, "uid", "subject", true, api.ObjectStorageResult{})
		if r.Delete == "NotNeeded" || r.Delete == "Succeeded" {
			t.Fatal(r)
		}
	}
}

func TestLegacyBucketRecoveryQueriesBackend(t *testing.T) {
	const bucket = "a-.b"
	const key = "prefix +/测试/kubecan-uid"
	for _, tc := range []struct{ code, want string }{{"NoSuchBucket", "Succeeded"}, {"AccessDenied", "Unknown"}, {"InvalidBucketName", "Unknown"}, {"", "Succeeded"}} {
		t.Run(tc.code, func(t *testing.T) {
			var calls []string
			store := testNamedBucket(t, bucket, func(r *http.Request) (*http.Response, error) {
				q := r.URL.Query()
				if q.Get("X-Amz-Signature") == "" || q.Get("X-Amz-Security-Token") != "session" {
					t.Fatal("unsigned recovery")
				}
				calls = append(calls, r.Method)
				if q.Has("versions") {
					if r.URL.Path != "/"+bucket+"/" || q.Get("prefix") != key {
						t.Fatal(r.URL.Path, q.Get("prefix"))
					}
					if tc.code != "" {
						return s3Response(403, tc.code), nil
					}
					w := httptest.NewRecorder()
					fmt.Fprintf(w, `<ListVersionsResult><Version><Key>%s</Key><VersionId>ours</VersionId><ETag>"m"</ETag></Version></ListVersionsResult>`, key)
					return w.Result(), nil
				}
				if r.URL.Path != "/"+bucket+"/"+key || q.Get("versionId") != "ours" || r.Header.Get("If-Match") != `"m"` {
					t.Fatal(r.URL.Path, r.Header.Get("If-Match"))
				}
				if r.Method == http.MethodGet {
					return objectRead("kubecan:uid\n", `"m"`), nil
				}
				checkSignedDelete(t, r, "ours", `"m"`)
				return s3Response(204, ""), nil
			})
			got := checkObject(t.Context(), store, bucket, "uid", true, api.ObjectStorageResult{Key: key})
			expected := []string{"GET"}
			if tc.code == "" {
				expected = []string{"GET", "GET", "DELETE"}
			}
			if got.Delete != tc.want || !slices.Equal(calls, expected) {
				t.Fatal(got, calls)
			}
		})
	}
}
