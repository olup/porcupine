package s3client

import (
	"crypto/sha256"
	"encoding/hex"
	"net"
	"net/url"
	"strings"
)

func NamespaceOwnershipID(endpoint, region, bucket, prefix string) string {
	identity := sha256.Sum256([]byte(strings.Join([]string{endpoint, region, bucket, strings.TrimSuffix(prefix, "/")}, "\x00")))
	return hex.EncodeToString(identity[:])
}

// ValidEndpoint accepts HTTPS and explicitly local HTTP stores.
func ValidEndpoint(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" && u.Path != "/" {
		return false
	}
	if u.Scheme == "https" {
		return true
	}
	if u.Scheme != "http" {
		return false
	}
	host := strings.ToLower(u.Hostname())
	ip := net.ParseIP(host)
	return host == "localhost" || host == "minio" || strings.HasSuffix(host, ".internal") || strings.HasSuffix(host, ".local") || ip != nil && (ip.IsLoopback() || ip.IsPrivate())
}
