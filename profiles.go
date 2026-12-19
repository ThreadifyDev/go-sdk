package threadify

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// ProfileDataOptions configures a profile data read.
type ProfileDataOptions struct {
	Sections []string
	Range    string
	Version  int
}

// ProfileEntitiesOptions configures a paginated/incremental entity profile export.
type ProfileEntitiesOptions struct {
	Sections     []string
	Range        string
	Version      int
	UpdatedSince string
	Limit        int
	Offset       int
	ExcludeData  bool
}

// ProfileDataMeta identifies the profile definition version that produced a response.
type ProfileDataMeta struct {
	Slug    string   `json:"slug"`
	Name    string   `json:"name"`
	Version int      `json:"version"`
	Refs    []string `json:"refs"`
}

// ProfileDataEntityMeta identifies one entity record.
type ProfileDataEntityMeta struct {
	ID           string `json:"id,omitempty"`
	Ref          string `json:"ref"`
	Name         string `json:"name,omitempty"`
	CreatedAt    string `json:"createdAt,omitempty"`
	LastActiveAt string `json:"lastActiveAt,omitempty"`
}

// ProfileSectionData holds one section's metadata and evaluated field values.
type ProfileSectionData struct {
	Key         string         `json:"key"`
	Label       string         `json:"label"`
	Description string         `json:"description,omitempty"`
	Data        map[string]any `json:"data"`
}

// ProfileDataResponse is returned by GetProfile.
type ProfileDataResponse struct {
	Profile     ProfileDataMeta               `json:"profile"`
	Entity      ProfileDataEntityMeta         `json:"entity"`
	Range       string                        `json:"range"`
	EvaluatedAt string                        `json:"evaluatedAt"`
	Sections    map[string]ProfileSectionData `json:"sections"`
	Data        map[string]map[string]any     `json:"data"`
}

// ProfileSectionResponse is returned by GetProfileSection.
type ProfileSectionResponse struct {
	Profile     ProfileDataMeta       `json:"profile"`
	Entity      ProfileDataEntityMeta `json:"entity"`
	Range       string                `json:"range"`
	EvaluatedAt string                `json:"evaluatedAt"`
	Section     ProfileSectionData    `json:"section"`
}

// ProfileEntityExportItem pairs an entity with its evaluated sections.
type ProfileEntityExportItem struct {
	Entity   ProfileDataEntityMeta         `json:"entity"`
	Sections map[string]ProfileSectionData `json:"sections,omitempty"`
	Data     map[string]map[string]any     `json:"data,omitempty"`
}

// ProfileEntitiesResponse is returned by ListProfileEntities.
type ProfileEntitiesResponse struct {
	Profile     ProfileDataMeta           `json:"profile"`
	Range       string                    `json:"range"`
	EvaluatedAt string                    `json:"evaluatedAt"`
	TotalCount  int                       `json:"totalCount"`
	Limit       int                       `json:"limit"`
	Offset      int                       `json:"offset"`
	Items       []ProfileEntityExportItem `json:"items"`
}

func (g *GraphQLClient) restBaseURL() string {
	trimmed := strings.TrimRight(g.url, "/")
	return strings.TrimSuffix(trimmed, "/graphql")
}

func (g *GraphQLClient) restGet(ctx context.Context, path string, query url.Values, out any) error {
	requestCtx, cancel, err := boundedContext(ctx, g.requestTimeout)
	if err != nil {
		return fmt.Errorf("profile API request: %w", err)
	}
	defer cancel()

	endpoint := g.restBaseURL() + path
	if encoded := query.Encode(); encoded != "" {
		endpoint += "?" + encoded
	}
	req, err := http.NewRequestWithContext(requestCtx, http.MethodGet, endpoint, http.NoBody)
	if err != nil {
		return fmt.Errorf("create profile API request: %w", err)
	}
	req.Header.Set("Accept", jsonType)
	req.Header.Set(apiKeyHeader, g.apiKey)

	resp, err := g.client.Do(req)
	if err != nil {
		return fmt.Errorf("profile API request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("read profile API response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("profile API request failed (%d): %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("decode profile API response: %w", err)
	}
	return nil
}

func buildProfileQueryParams(sections []string, rangeVal string, version int) url.Values {
	q := url.Values{}
	if len(sections) > 0 {
		q.Set("sections", strings.Join(sections, ","))
	}
	if strings.TrimSpace(rangeVal) != "" {
		q.Set("range", strings.TrimSpace(rangeVal))
	}
	if version > 0 {
		q.Set("version", strconv.Itoa(version))
	}
	return q
}

// GetProfile fetches evaluated sectioned profile data for an entity.
func (dr *DataRetriever) GetProfile(ctx context.Context, slug, refValue string, opts ...ProfileDataOptions) (*ProfileDataResponse, error) {
	if strings.TrimSpace(slug) == "" || strings.TrimSpace(refValue) == "" {
		return nil, fmt.Errorf("slug and refValue are required")
	}
	var opt ProfileDataOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	path := fmt.Sprintf("/v1/profiles/%s/entities/%s", url.PathEscape(slug), url.PathEscape(refValue))
	q := buildProfileQueryParams(opt.Sections, opt.Range, opt.Version)
	var out ProfileDataResponse
	if err := dr.client.restGet(ctx, path, q, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// GetProfileSection fetches one named section of an entity's profile data.
func (dr *DataRetriever) GetProfileSection(ctx context.Context, slug, refValue, section string, opts ...ProfileDataOptions) (*ProfileSectionResponse, error) {
	if strings.TrimSpace(slug) == "" || strings.TrimSpace(refValue) == "" || strings.TrimSpace(section) == "" {
		return nil, fmt.Errorf("slug, refValue, and section are required")
	}
	var opt ProfileDataOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	path := fmt.Sprintf("/v1/profiles/%s/entities/%s/sections/%s", url.PathEscape(slug), url.PathEscape(refValue), url.PathEscape(section))
	q := buildProfileQueryParams(nil, opt.Range, opt.Version)
	var out ProfileSectionResponse
	if err := dr.client.restGet(ctx, path, q, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// ListProfileEntities lists or incrementally exports entity profiles with sectioned data.
func (dr *DataRetriever) ListProfileEntities(ctx context.Context, slug string, opts ...ProfileEntitiesOptions) (*ProfileEntitiesResponse, error) {
	if strings.TrimSpace(slug) == "" {
		return nil, fmt.Errorf("slug is required")
	}
	var opt ProfileEntitiesOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	q := buildProfileQueryParams(opt.Sections, opt.Range, opt.Version)
	if strings.TrimSpace(opt.UpdatedSince) != "" {
		q.Set("updated_since", strings.TrimSpace(opt.UpdatedSince))
	}
	if opt.Limit > 0 {
		q.Set("limit", strconv.Itoa(opt.Limit))
	}
	if opt.Offset > 0 {
		q.Set("offset", strconv.Itoa(opt.Offset))
	}
	if opt.ExcludeData {
		q.Set("include_data", "false")
	}
	path := fmt.Sprintf("/v1/profiles/%s/entities", url.PathEscape(slug))
	var out ProfileEntitiesResponse
	if err := dr.client.restGet(ctx, path, q, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// GetProfile fetches evaluated sectioned profile data for an entity.
func (c *Connection) GetProfile(ctx context.Context, slug, refValue string, opts ...ProfileDataOptions) (*ProfileDataResponse, error) {
	dr, err := c.getDataRetriever()
	if err != nil {
		return nil, err
	}
	return dr.GetProfile(ctx, slug, refValue, opts...)
}

// GetProfileSection fetches one named section of an entity's profile data.
func (c *Connection) GetProfileSection(ctx context.Context, slug, refValue, section string, opts ...ProfileDataOptions) (*ProfileSectionResponse, error) {
	dr, err := c.getDataRetriever()
	if err != nil {
		return nil, err
	}
	return dr.GetProfileSection(ctx, slug, refValue, section, opts...)
}

// ListProfileEntities lists or incrementally exports entity profiles with sectioned data.
func (c *Connection) ListProfileEntities(ctx context.Context, slug string, opts ...ProfileEntitiesOptions) (*ProfileEntitiesResponse, error) {
	dr, err := c.getDataRetriever()
	if err != nil {
		return nil, err
	}
	return dr.ListProfileEntities(ctx, slug, opts...)
}
