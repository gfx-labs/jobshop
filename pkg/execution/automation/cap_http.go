package automation

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"go.starlark.net/starlark"
	"go.starlark.net/starlarkstruct"
)

// RequestURL validates destinations before any external request is started.
func httpRequestURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u == nil || (u.Scheme != "https" && u.Scheme != "http") || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return nil, errors.New("URL must be http(s) with a host and without credentials or fragment")
	}
	return u, nil
}

func origin(u *url.URL) string {
	port := u.Port()
	if port == "" {
		if u.Scheme == "https" {
			port = "443"
		} else {
			port = "80"
		}
	}
	return strings.ToLower(u.Scheme+"://"+u.Hostname()) + ":" + port
}

// ParseOrigin validates and normalizes a host origin grant.
func parseHTTPOrigin(raw string) (string, error) {
	u, err := httpRequestURL(raw)
	if err != nil {
		return "", err
	}
	if (u.Path != "" && u.Path != "/") || u.RawQuery != "" {
		return "", errors.New("origin must not include path or query")
	}
	return origin(u), nil
}

func allowedOrigin(u *url.URL, origins []string) bool {
	for _, raw := range origins {
		candidate, err := parseHTTPOrigin(raw)
		if err == nil && candidate == origin(u) {
			return true
		}
	}
	return false
}

// httpCall executes http.get, http.post, or http.request under the host's grants and limits.
func httpCall(host Host, fn *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
	options := host.Options()
	if !options.AllowHTTP {
		return nil, errors.New("HTTP capability is disabled by host")
	}
	var method, raw, auth, timeout, body string
	var headers *starlark.Dict
	var jsonBody starlark.Value = starlark.None
	if fn.Name() == "http.request" {
		if err := starlark.UnpackArgs(fn.Name(), args, kwargs, "method", &method, "url", &raw, "headers?", &headers, "auth?", &auth, "timeout?", &timeout, "body?", &body, "json?", &jsonBody); err != nil {
			return nil, err
		}
		method = strings.ToUpper(strings.TrimSpace(method))
		switch method {
		case http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
		default:
			return nil, fmt.Errorf("http.request: unsupported method %q", method)
		}
	} else {
		if err := starlark.UnpackArgs(fn.Name(), args, kwargs, "url", &raw, "headers?", &headers, "auth?", &auth, "timeout?", &timeout, "body?", &body, "json?", &jsonBody); err != nil {
			return nil, err
		}
		method = http.MethodGet
		if fn.Name() == "http.post" {
			method = http.MethodPost
		}
	}
	u, err := httpRequestURL(raw)
	if err != nil {
		return nil, err
	}
	if body != "" && jsonBody != starlark.None {
		return nil, errors.New("http: body and json are mutually exclusive")
	}
	if jsonBody != starlark.None {
		encoded, marshalErr := encodeJSONBody(jsonBody, options.Limits.DataBytes)
		if marshalErr != nil {
			return nil, marshalErr
		}
		body = string(encoded)
	}
	if len(body) > options.Limits.DataBytes {
		return nil, errors.New("HTTP request body byte limit exceeded")
	}
	if method == http.MethodGet && body != "" {
		if fn.Name() == "http.get" {
			return nil, errors.New("http.get does not accept a body")
		}
		return nil, errors.New("http.request GET does not accept a body")
	}
	ctx, cancel, err := CallContext(host, timeout)
	if err != nil {
		return nil, err
	}
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, u.String(), strings.NewReader(body))
	if err != nil {
		return nil, errors.New("could not construct HTTP request")
	}
	parsedHeaders, err := parseHeaders(headers, options.Limits.DataBytes, "HTTP header values must be strings")
	if err != nil {
		return nil, err
	}
	for key, text := range parsedHeaders {
		req.Header.Set(key, text)
	}
	if jsonBody != starlark.None {
		req.Header.Set("Content-Type", "application/json")
	}
	credentialed := auth != ""
	if credentialed {
		credential, ok := options.Auth[auth]
		if !ok {
			if options.ResolveAuth == nil {
				return nil, errors.New("unknown HTTP credential handle")
			}
			resolved, resolveErr := options.ResolveAuth(ctx, auth)
			if resolveErr != nil {
				return nil, resolveErr
			}
			credential = resolved
			for _, s := range credential.Secrets {
				host.AddSecret(s)
			}
			for key, value := range credential.Headers {
				for _, s := range headerSecrets(key, value) {
					host.AddSecret(s)
				}
			}
		}
		if !allowedOrigin(u, credential.Origins) {
			return nil, errors.New("HTTP credential is not granted for destination origin")
		}
		for key, value := range credential.Headers {
			req.Header.Set(key, value)
		}
	}
	// No cookie jar: cookies could add host credentials outside our origin policy.
	client := http.Client{
		CheckRedirect: func(next *http.Request, via []*http.Request) error {
			if len(via) >= 10 {
				return errors.New("HTTP redirect limit exceeded")
			}
			if _, err := httpRequestURL(next.URL.String()); err != nil {
				return err
			}
			if origin(next.URL) != origin(u) {
				if credentialed {
					return errors.New("cross-origin credential redirect refused")
				}
				// Custom headers may be credentials too, so retain no caller headers.
				next.Header = make(http.Header)
			}
			return nil
		},
	}
	host.MarkStarted()
	response, err := client.Do(req)
	if err != nil {
		return nil, errors.New("HTTP request failed or was cancelled")
	}
	defer func() { _ = response.Body.Close() }()
	data, err := ReadBounded(response.Body, options.Limits.OutputBytes)
	if err != nil {
		return nil, fmt.Errorf("HTTP response: %w", err)
	}
	host.MarkCompleted()
	return httpResponseValue(response.StatusCode, data, lowerHeaders(response.Header), options)
}

func parseHeaders(headers *starlark.Dict, limit int, nonStringErr string) (map[string]string, error) {
	out := map[string]string{}
	if headers == nil {
		return out, nil
	}
	raw, err := FromValue(headers, limit)
	if err != nil {
		return nil, err
	}
	for key, value := range raw.(map[string]any) {
		text, ok := value.(string)
		if !ok {
			return nil, errors.New(nonStringErr)
		}
		out[key] = text
	}
	return out, nil
}

func lowerHeaders(header http.Header) map[string]any {
	out := make(map[string]any, len(header))
	for key, values := range header {
		out[strings.ToLower(key)] = strings.Join(values, ", ")
	}
	return out
}

// ResponseValue is the response struct http and github calls return.
func httpResponseValue(status int, data []byte, responseHeaders map[string]any, options Options) (starlark.Value, error) {
	attrs := starlark.StringDict{"status_code": starlark.MakeInt(status), "body": starlark.String(data), "text": starlark.String(data)}
	headerValue, err := ToValue(responseHeaders, options.Limits.DataBytes)
	if err != nil {
		return nil, err
	}
	attrs["headers"] = headerValue
	attrs["json"] = starlark.NewBuiltin("response.json", func(_ *starlark.Thread, _ *starlark.Builtin, args starlark.Tuple, kwargs []starlark.Tuple) (starlark.Value, error) {
		if err := starlark.UnpackArgs("response.json", args, kwargs); err != nil {
			return nil, err
		}
		value, err := DecodeJSON(data)
		if err != nil {
			return nil, errors.New("HTTP response is not valid JSON")
		}
		return ToValue(value, options.Limits.DataBytes)
	})
	return starlarkstruct.FromStringDict(starlark.String("response"), attrs), nil
}

// restoreHTTPResponse validates a recorded response and reconstructs its live .json method.
func restoreHTTPResponse(fields map[string]any, options Options) (starlark.Value, error) {
	invalid := errors.New("recorded capability result does not match its capability contract")
	status, ok := recordedInt(fields["status_code"])
	if !ok || status < 100 || status > 999 {
		return nil, invalid
	}
	body, ok := fields["body"].(string)
	if !ok || len(body) > options.Limits.OutputBytes {
		return nil, invalid
	}
	if text, exists := fields["text"]; exists {
		if text != body {
			return nil, invalid
		}
	}
	headers, ok := fields["headers"].(map[string]any)
	if !ok {
		return nil, invalid
	}
	for _, value := range headers {
		if _, ok := value.(string); !ok {
			return nil, invalid
		}
	}
	metadata := map[string]any{"status_code": status, "headers": headers}
	encodedMetadata, err := json.Marshal(metadata)
	if err != nil || len(encodedMetadata) > options.Limits.DataBytes {
		return nil, invalid
	}
	return httpResponseValue(status, []byte(body), headers, options)
}
