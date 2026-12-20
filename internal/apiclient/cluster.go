package apiclient

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/moostackhq/moostack/internal/server"
	"github.com/moostackhq/moostack/internal/store"
)

func (c *Client) BootstrapCluster(ctx context.Context, req server.BootstrapClusterRequest) error {
	return c.doJSON(ctx, http.MethodPost, "/api/v1/cluster/bootstrap", req, nil)
}

func (c *Client) ClusterStateSnapshot(ctx context.Context) (server.ClusterStateSnapshotResponse, error) {
	var resp server.ClusterStateSnapshotResponse
	err := c.doJSON(ctx, http.MethodGet, "/api/v1/cluster/state", nil, &resp)
	return resp, err
}

func (c *Client) PlanCluster(ctx context.Context, req server.ClusterPlanRequest) (server.ClusterPlanResponse, error) {
	var resp server.ClusterPlanResponse
	err := c.doJSON(ctx, http.MethodPost, "/api/v1/cluster/plan", req, &resp)
	return resp, err
}

func (c *Client) ApplyCluster(ctx context.Context, req server.ClusterApplyRequest) (store.Operation, bool, error) {
	return c.doMutationJSON(ctx, http.MethodPost, "/api/v1/cluster/apply", req)
}

func (c *Client) ReportDomainReady(ctx context.Context, opID string, req server.DomainReadyRequest) error {
	opID = strings.TrimSpace(opID)
	if opID == "" || opID == "." || opID == ".." || strings.ContainsAny(opID, "/\\") {
		return fmt.Errorf("invalid operation id %q", opID)
	}
	return c.doJSON(ctx, http.MethodPost, "/api/v1/operations/"+url.PathEscape(opID)+"/domain-ready", req, nil)
}

func (c *Client) ExportCluster(ctx context.Context) ([]byte, error) {
	reqCtx, cancel := context.WithTimeout(ctx, unaryTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, c.baseURL+"/api/v1/cluster/export", nil)
	if err != nil {
		return nil, err
	}
	c.applyAuth(req)
	res, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, decodeAPIError(res)
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, maxExportBytes+1))
	if err != nil {
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		return nil, err
	}
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	if len(data) > maxExportBytes {
		return nil, fmt.Errorf("exported cluster.yaml exceeds maximum size of %d bytes", maxExportBytes)
	}
	return data, nil
}
