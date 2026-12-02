package probe

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	api "github.com/chizhang21/kubecan/api/v1alpha1"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/minio/minio-go/v7/pkg/s3utils"
	"github.com/minio/minio-go/v7/pkg/signer"
)

const objectRequestTimeout = 12 * time.Second

var errIdentityMismatch = errors.New("WorkloadIdentityMismatch")
var regionLabel = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)

// Bucket names admitted by the previous CRD can require path-style recovery.
var legacyBucketName = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)

func LegacyObjectBucket(name string) bool {
	return legacyBucketName.MatchString(name) && s3utils.CheckValidBucketName(name) != nil
}

type s3Bucket struct {
	presign    func(context.Context, string, string, string, time.Duration, url.Values, http.Header) (*url.URL, error)
	client     *minio.Client
	httpClient *http.Client
}

type serviceAccountToken struct{ path, subject string }

func (t serviceAccountToken) webIdentity() (*credentials.WebIdentityToken, error) {
	token, err := os.ReadFile(t.path)
	if err != nil {
		return nil, err
	}
	parts := strings.Split(string(token), ".")
	if len(parts) != 3 {
		return nil, errIdentityMismatch
	}
	data, err := base64.RawURLEncoding.DecodeString(parts[1])
	var claims struct {
		Subject string `json:"sub"`
	}
	if err != nil || json.Unmarshal(data, &claims) != nil || claims.Subject != t.subject {
		return nil, errIdentityMismatch
	}
	// STS verifies the signature and audience of these exact bytes.
	return &credentials.WebIdentityToken{Token: string(token)}, nil
}

// Both default service endpoints use the DNS suffix of the AWS partition.
func partitionSuffix(region string) string {
	switch {
	case strings.HasPrefix(region, "cn-"):
		return "amazonaws.com.cn"
	case strings.HasPrefix(region, "eusc-"):
		return "amazonaws.eu"
	case strings.HasPrefix(region, "us-iso-"):
		return "c2s.ic.gov"
	case strings.HasPrefix(region, "us-isob-"):
		return "sc2s.sgov.gov"
	case strings.HasPrefix(region, "eu-isoe-"):
		return "cloud.adc-e.uk"
	case strings.HasPrefix(region, "us-isof-"):
		return "csp.hci.ic.gov"
	default:
		return "amazonaws.com"
	}
}

func serviceEndpoint(configured, service, region string) (*url.URL, error) {
	if configured == "" {
		configured = "https://" + service + "." + region + "." + partitionSuffix(region)
	}
	u, err := url.Parse(configured)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return nil, errors.New("InvalidStorageEndpoint")
	}
	return u, nil
}

func objectClient(ctx context.Context, spec api.ObjectStorageCheck, subject string, h *http.Client) (*s3Bucket, error) {
	role, token := os.Getenv("AWS_ROLE_ARN"), os.Getenv("AWS_WEB_IDENTITY_TOKEN_FILE")
	if role == "" || token == "" {
		return nil, errors.New("WorkloadIdentityMissing")
	}
	region := spec.Region
	if region == "aws-global" {
		region = "us-east-1"
	}
	if !regionLabel.MatchString(region) {
		return nil, errors.New("InvalidStorageRegion")
	}
	endpoint, err := serviceEndpoint(spec.Endpoint, "s3", region)
	if err != nil {
		return nil, err
	}
	sts, err := serviceEndpoint(os.Getenv("AWS_ENDPOINT_URL_STS"), "sts", region)
	if err != nil {
		return nil, err
	}
	creds, err := credentials.NewSTSWebIdentity(sts.String(), serviceAccountToken{token, subject}.webIdentity, func(p *credentials.STSWebIdentity) {
		p.RoleARN = role
		p.Client = h
	})
	if err != nil {
		return nil, err
	}
	value, err := creds.GetWithContext(&credentials.CredContext{Context: ctx})
	if errors.Is(err, errIdentityMismatch) {
		return nil, errIdentityMismatch
	}
	if err != nil {
		return nil, fmt.Errorf("WorkloadIdentityUnavailable: %s", objectError(err))
	}
	if value.AccessKeyID == "" || value.SecretAccessKey == "" || value.SessionToken == "" {
		return nil, errors.New("WorkloadIdentityUnavailable: incomplete STS credentials")
	}
	opts := &minio.Options{Creds: creds, Region: region, Secure: true, Transport: h.Transport, MaxRetries: 1}
	if spec.Endpoint != "" {
		opts.BucketLookup = minio.BucketLookupPath
	}
	client, err := minio.New(endpoint.Host, opts)
	if err != nil {
		return nil, errors.New("InvalidStorageEndpoint")
	}
	client.SetS3EnableDualstack(false)
	store := &s3Bucket{client: client, httpClient: h, presign: client.PresignHeader}
	if LegacyObjectBucket(spec.Bucket) {
		// Old clients could PUT to these names on a custom service. Ask the same
		// endpoint about versions, even though the new high-level client rejects the name.
		store.presign = func(ctx context.Context, method, bucket, key string, expiry time.Duration, q url.Values, headers http.Header) (*url.URL, error) {
			u := *endpoint
			u.Path, u.RawQuery = "/"+bucket+"/"+key, q.Encode()
			u.RawPath = s3utils.EncodePath(u.Path)
			req := http.Request{Method: method, URL: &u, Header: headers}
			signed := signer.PreSignV4(req, value.AccessKeyID, value.SecretAccessKey, value.SessionToken, region, int64(expiry.Seconds()))
			return signed.URL, nil
		}
	}
	return store, nil
}

func quotedETag(tag string) string {
	if tag == "" || strings.HasPrefix(tag, `"`) {
		return tag
	}
	return `"` + tag + `"`
}

func (s *s3Bucket) putMarker(ctx context.Context, bucket, key string, marker []byte) (minio.UploadInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, objectRequestTimeout)
	defer cancel()
	opts := minio.PutObjectOptions{DisableMultipart: true, DisableContentSha256: true}
	opts.SetMatchETagExcept("*")
	return s.client.PutObject(ctx, bucket, key, bytes.NewReader(marker), int64(len(marker)), opts)
}

func (s *s3Bucket) readMarker(ctx context.Context, bucket string, r api.ObjectStorageResult, marker []byte) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, objectRequestTimeout)
	defer cancel()
	q := url.Values{}
	if r.VersionID != "" {
		q.Set("versionId", r.VersionID)
	}
	headers := make(http.Header)
	if r.ETag != "" {
		headers.Set("If-Match", quotedETag(r.ETag))
	}
	obj, err := s.request(ctx, http.MethodGet, bucket, r.Key, q, headers)
	if err != nil {
		return false, err
	}
	defer obj.Close()
	body, err := io.ReadAll(io.LimitReader(obj, int64(len(marker)+1)))
	return bytes.Equal(body, marker), err
}

// Use the signed request directly for conditional DELETE and explicit listing
// cursors. Receipts created by the previous client use quoted ETags as well.
func (s *s3Bucket) request(ctx context.Context, method, bucket, key string, q url.Values, headers http.Header) (io.ReadCloser, error) {
	u, err := s.presign(ctx, method, bucket, key, time.Minute, q, headers)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), nil)
	if err != nil {
		return nil, err
	}
	if headers != nil {
		req.Header = headers
	}
	resp, err := s.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return resp.Body, nil
	}
	defer resp.Body.Close()
	var e minio.ErrorResponse
	_ = xml.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&e)
	e.StatusCode = resp.StatusCode
	return nil, e
}

func (s *s3Bucket) deleteMarker(ctx context.Context, bucket string, r api.ObjectStorageResult) error {
	version := r.VersionID
	if version == "" {
		// Naming the null version avoids creating a delete marker.
		version = "null"
	}
	headers := make(http.Header)
	if r.ETag != "" {
		headers.Set("If-Match", quotedETag(r.ETag))
	}
	body, err := s.request(ctx, http.MethodDelete, bucket, r.Key, url.Values{"versionId": {version}}, headers)
	if err != nil {
		return err
	}
	return body.Close()
}

type objectVersions struct {
	XMLName  xml.Name `xml:"ListVersionsResult"`
	Versions []struct {
		Key       string
		ETag      string
		VersionID string `xml:"VersionId"`
	} `xml:"Version"`
	IsTruncated         bool
	NextKeyMarker       string
	NextVersionIDMarker string `xml:"NextVersionIdMarker"`
}

func (s *s3Bucket) versionPage(ctx context.Context, bucket, prefix, keyMarker, versionMarker string) (objectVersions, error) {
	q := url.Values{"versions": {""}, "prefix": {prefix}}
	if keyMarker != "" {
		q.Set("key-marker", keyMarker)
	}
	if versionMarker != "" {
		q.Set("version-id-marker", versionMarker)
	}
	var page objectVersions
	body, err := s.request(ctx, http.MethodGet, bucket, "", q, nil)
	if err != nil {
		return page, err
	}
	defer body.Close()
	err = xml.NewDecoder(body).Decode(&page)
	return page, err
}

// Diagnostic codes exclude signed requests, token contents and backend response bodies.
func objectError(err error) string {
	var s3Err minio.ErrorResponse
	var stsErr credentials.ErrorResponse
	var code string
	if errors.As(err, &s3Err) {
		code = s3Err.Code
	} else if errors.As(err, &stsErr) {
		code = stsErr.STSError.Code
	}
	switch code {
	case "PermanentRedirect", "ConditionalRequestConflict", "XMinioStorageFull", "AuthorizationHeaderMalformed", "BadDigest", "AccessDenied", "NoSuchBucket", "InvalidBucketName", "InvalidAccessKeyId", "InvalidToken", "SignatureDoesNotMatch", "InvalidRequest", "PreconditionFailed", "NoSuchKey", "NoSuchVersion", "ExpiredToken", "InvalidIdentityToken", "InternalError", "SlowDown", "NotImplemented", "InvalidVersionId", "MethodNotAllowed", "NoSuchEntity", "ValidationError", "IDPRejectedClaim", "IDPCommunicationError":
		return code
	}
	if s3Err.StatusCode != 0 {
		return fmt.Sprintf("HTTP%d", s3Err.StatusCode)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "Timeout"
	}
	return "RequestFailed"
}

func rejectedObjectWrite(err error) bool {
	// S3 rejected the request before creating the object. A transport error,
	// server error or timeout can leave the outcome unknown.
	var response minio.ErrorResponse
	if errors.As(err, &response) && response.StatusCode != 0 {
		if (response.StatusCode == 409 && objectError(err) == "ConditionalRequestConflict") || (response.StatusCode == 301 && objectError(err) == "PermanentRedirect") {
			return true
		}
		switch response.StatusCode {
		case 400, 401, 403, 404, 405, 411, 412, 413, 414, 415, 422:
			return true
		}
		return false
	}
	var dns *net.DNSError
	var op *net.OpError
	var cert *tls.CertificateVerificationError
	if errors.As(err, &dns) || (errors.As(err, &op) && op.Op == "dial") || errors.As(err, &cert) {
		return true
	}
	switch objectError(err) {
	case "PermanentRedirect", "ConditionalRequestConflict", "PreconditionFailed", "AccessDenied", "NoSuchBucket", "InvalidBucketName", "InvalidAccessKeyId", "InvalidToken", "ExpiredToken", "AuthorizationHeaderMalformed", "BadDigest", "SignatureDoesNotMatch", "InvalidRequest":
		return true
	}
	return false
}
