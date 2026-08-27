package redact

import (
	"crypto/sha256"
	"fmt"
	"net/http"
	"strings"
)

var sensitiveHeaders = []string{
	"x-api-key",
	"api-key",
	"authorization",
	"anthropic-api-key",
	"openai-api-key",
	"bearer",
	"cookie",
}

// Headers returns a copy of headers with credential values replaced by a
// SHA256 digest, so traces stay useful for correlation without storing secrets.
func Headers(headers http.Header) http.Header {
	sanitized := make(http.Header, len(headers))

	for key, values := range headers {
		lowerKey := strings.ToLower(key)
		isSensitive := false

		for _, sensitive := range sensitiveHeaders {
			if strings.Contains(lowerKey, sensitive) {
				isSensitive = true
				break
			}
		}

		if isSensitive {
			hashedValues := make([]string, len(values))
			for i, value := range values {
				hash := sha256.Sum256([]byte(value))
				hashedValues[i] = fmt.Sprintf("sha256:%x", hash)
			}
			sanitized[key] = hashedValues
		} else {
			sanitized[key] = values
		}
	}

	return sanitized
}
