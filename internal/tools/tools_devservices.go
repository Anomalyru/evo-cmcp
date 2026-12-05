// SPDX-FileCopyrightText: 2026 ООО «Облачные технологии» (Cloud.ru)
// SPDX-License-Identifier: Apache-2.0

package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	clierrors "github.com/cloud-ru/evo-cmcp/internal/errors"
	"github.com/cloud-ru/evo-cmcp/internal/i18n"
)

const (
	repoProjectURL     = "https://devtools.api.cloud.ru/repo/api/v1/project/"
	workflowProjectURL = "https://devtools.api.cloud.ru/workflow/v1/project/"
	edsMaxResponse     = 2 << 20
)

func edsHTTPClient() *http.Client {
	return &http.Client{
		Timeout: 30 * time.Second,
		// The nonstandard X-API-KEY header must never follow a redirect.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

var edsHTTP = edsHTTPClient()

// Decode only metadata. Full responses can contain credential-bearing clone
// URLs, repository URLs, pipeline configuration and snapshots.
type edsRepository struct {
	ID            string `json:"id"`
	Name          string `json:"name"`
	Description   string `json:"description,omitempty"`
	Type          string `json:"type,omitempty"`
	Visibility    string `json:"visibility_level,omitempty"`
	DefaultBranch string `json:"default_branch,omitempty"`
	UpdatedAt     string `json:"updated_at,omitempty"`
}

type edsApplication struct {
	ID           string `json:"id"`
	Name         string `json:"name"`
	Status       string `json:"status,omitempty"`
	Branch       string `json:"branch,omitempty"`
	RepositoryID string `json:"repository_id,omitempty"`
	PipelineID   string `json:"pipeline_id,omitempty"`
	RunID        string `json:"run_id,omitempty"`
	UpdatedAt    string `json:"updated_at,omitempty"`
}

type edsRun struct {
	ID         string `json:"id"`
	Branch     string `json:"branch,omitempty"`
	Status     string `json:"status,omitempty"`
	PipelineID string `json:"pipeline_id,omitempty"`
	CreatedAt  string `json:"created_at,omitempty"`
	UpdatedAt  string `json:"updated_at,omitempty"`
}

type edsRepositories struct {
	Repositories []edsRepository `json:"repositories"`
	Total        *int            `json:"total,omitempty"`
}

type edsApplications struct {
	Applications []edsApplication `json:"applications"`
	Total        *int             `json:"total,omitempty"`
}

type edsRuns struct {
	Runs  []edsRun `json:"runs"`
	Total *int     `json:"total,omitempty"`
}

func edsPageSchema(props map[string]any) map[string]any {
	props["limit"] = inRange(1, 100, intProp("Page size (default 50, max 100)."))
	props["offset"] = inRange(0, 2147483647, intProp("Page offset (default 0)."))
	return objSchema(props)
}

// edsRead wires a fixed project-relative API path. Tool schemas validate
// every path ID as a UUID; query arguments are encoded by url.Values.
func edsRead[T any](r *Registry, base, path, idArg string, filters url.Values) Handler {
	return func(ctx context.Context, args map[string]any) (string, bool) {
		eng, err := r.engineFor(ctx, nil)
		if err != nil {
			return errResult(err), true
		}
		project, key := eng.Config.ProjectID, os.Getenv("EDS_API_KEY")
		if !isUUID(project) || !strings.EqualFold(project, os.Getenv("EDS_PROJECT_ID")) {
			return errResult(clierrors.New(clierrors.CodeConfigInvalid,
				i18n.T("EDS_PROJECT_ID must match the active evo project UUID", "EDS_PROJECT_ID должен совпадать с UUID активного проекта evo"), "")), true
		}
		if strings.TrimSpace(key) == "" {
			return errResult(clierrors.New(clierrors.CodeAuthRequired,
				i18n.T("EDS API key is missing", "Нет API-ключа EDS"),
				i18n.T("Supply EDS_API_KEY in the evo process environment.", "Передайте EDS_API_KEY в окружение процесса evo."))), true
		}

		target := base + project + path
		if idArg != "" {
			target += "/" + stringArg(args, idArg)
		} else {
			query := url.Values{
				"limit":  {strconv.Itoa(intArg(args, "limit", 50))},
				"offset": {strconv.Itoa(intArg(args, "offset", 0))},
			}
			for k, values := range filters {
				query[k] = values
			}
			for _, k := range []string{"search", "pipeline_id"} {
				if value := stringArg(args, k); value != "" {
					query.Set(k, value)
				}
			}
			target += "?" + query.Encode()
		}

		ctx, cancel := callCtx(ctx)
		defer cancel()
		var out T
		if err := edsGet(ctx, edsHTTP, target, key, &out); err != nil {
			return errResult(err), true
		}
		answer := toJSON(out)
		// Compare the JSON-escaped key too: even a metadata field could
		// contain a reflected key.
		encodedKey, _ := json.Marshal(key)
		if strings.Contains(answer, string(encodedKey[1:len(encodedKey)-1])) {
			return errResult(clierrors.New(clierrors.CodeAPIError,
				i18n.T("EDS API returned credential data", "API EDS вернул данные ключа доступа"), "")), true
		}
		return answer, false
	}
}

func edsGet(ctx context.Context, client *http.Client, target, key string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return clierrors.New(clierrors.CodeAPIError, i18n.T("Invalid EDS API request", "Некорректный запрос к API EDS"), "")
	}
	req.Header.Set("X-API-KEY", key)
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return clierrors.New(clierrors.CodeAPIUnreachable, i18n.T("EDS API request failed", "Не удалось обратиться к API EDS"), "")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		code := clierrors.CodeAPIError
		switch resp.StatusCode {
		case http.StatusUnauthorized, http.StatusForbidden:
			code = clierrors.CodeAuthFailed
		case http.StatusNotFound:
			code = clierrors.CodeNotFound
		case http.StatusTooManyRequests:
			code = clierrors.CodeAPIRateLimited
		}
		// Never return an upstream error message or the raw response body.
		return clierrors.New(code, i18n.Tf("EDS API returned HTTP %d", "API EDS вернул HTTP %d", resp.StatusCode), "")
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, edsMaxResponse+1))
	size := len(body)
	body = bytes.TrimSpace(body)
	if err != nil || size > edsMaxResponse || len(body) == 0 || body[0] != '{' || json.Unmarshal(body, out) != nil {
		return clierrors.New(clierrors.CodeAPIError, i18n.T("Invalid or oversized EDS response", "Некорректный или слишком большой ответ EDS"), "")
	}
	return nil
}
