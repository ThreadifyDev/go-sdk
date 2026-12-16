package threadify

import (
	"context"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"unicode"
)

const (
	schemeHTTP  = "http"
	schemeHTTPS = "https"
)

func validOptionalPort(u *url.URL) bool {
	if strings.HasSuffix(u.Host, ":") {
		return false
	}
	port := u.Port()
	if port == "" {
		return true
	}
	n, err := strconv.Atoi(port)
	return err == nil && n >= 1 && n <= 65535
}

func engineEndpoints(base string) (graphqlURL string, err error) {
	base = strings.TrimSpace(base)
	if base == "" {
		return "", fmt.Errorf("engineURL is required: pass your Threadify Engine URL, e.g. https://threadify.example.com")
	}
	u, err := url.Parse(base)
	if err != nil || u.Hostname() == "" || (u.Scheme != schemeHTTP && u.Scheme != schemeHTTPS) || u.User != nil || strings.ContainsAny(base, "?#") || strings.IndexFunc(base, unicode.IsSpace) >= 0 || !validOptionalPort(u) {
		return "", fmt.Errorf("engineURL must be an absolute HTTP(S) URL without credentials, query, or fragment")
	}
	path := strings.TrimRight(u.Path, "/")
	rawPath := strings.TrimRight(u.EscapedPath(), "/")
	u.Path, u.RawPath = path+"/graphql", rawPath+"/graphql"
	return u.String(), nil
}

func parseRefQueryInput(refs any) (RefQuery, error) {
	var q RefQuery
	switch value := refs.(type) {
	case *RefQuery:
		if value == nil {
			return q, fmt.Errorf("reference query is required")
		}
		return *value, nil
	case RefQuery:
		return value, nil
	case map[string]string:
		if len(value) != 1 {
			return q, fmt.Errorf("refs must contain exactly one reference pair")
		}
		for k, v := range value {
			q.RefKey, q.RefValue = k, v
		}
		return q, nil
	default:
		return q, fmt.Errorf("use a reference map or RefQuery")
	}
}

func referenceQuery(refs any, filters ...RefQuery) (*RefQuery, error) {
	q, err := parseRefQueryInput(refs)
	if err != nil {
		return nil, err
	}
	if len(filters) > 1 {
		return nil, fmt.Errorf("at most one filter object is allowed")
	}
	if len(filters) == 1 {
		key, value := q.RefKey, q.RefValue
		q = filters[0]
		q.RefKey, q.RefValue = key, value
	}
	if strings.TrimSpace(q.RefKey) == "" || strings.TrimSpace(q.RefValue) == "" {
		return nil, fmt.Errorf("reference key and value must be non-empty strings")
	}
	return &q, nil
}

func (c *Connection) GetThreadByRef(ctx context.Context, refs map[string]string) (*ArchivedThread, error) {
	threads, err := c.GetThreadsByRef(ctx, refs, RefQuery{Limit: 1})
	if err != nil || len(threads) == 0 {
		return nil, err
	}
	return threads[0], nil
}
