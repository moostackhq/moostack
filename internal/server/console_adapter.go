package server

import (
	"context"

	"github.com/moostackhq/moostack/internal/console"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/store"
)

type consoleAppManager struct {
	svc *Service
}

func (m *consoleAppManager) ClusterRuntime(ctx context.Context) (console.ClusterRuntimeInfo, error) {
	info, err := m.svc.readClusterRuntime(ctx)
	if err != nil {
		return console.ClusterRuntimeInfo{}, err
	}
	return console.ClusterRuntimeInfo{
		ClusterRevision: info.clusterRevision,
		Domain:          info.domain,
		DefaultStorage:  info.defaultStorage,
		StorageBackends: info.storageBackends,
	}, nil
}

func (m *consoleAppManager) GetAppRecord(ctx context.Context, ref model.AppRef) (store.AppRecord, error) {
	return m.svc.GetAppRecord(ctx, ref)
}

func (m *consoleAppManager) PlanApp(ctx context.Context, spec model.AppSpec, secretHashes map[string]string, deleteSecrets []string) (int64, int64, []string, error) {
	plan, err := m.svc.PlanApp(ctx, AppPlanRequest{
		Spec:          spec,
		SecretHashes:  secretHashes,
		DeleteSecrets: deleteSecrets,
	})
	if err != nil {
		return 0, 0, nil, err
	}
	return plan.AppRevision, plan.ClusterRevision, plan.MissingSecrets, nil
}

func (m *consoleAppManager) ApplyApp(ctx context.Context, spec model.AppSpec, expectedClusterRev, expectedAppRev int64, secrets map[string]string, deleteSecrets []string) (store.Operation, error) {
	info, err := m.svc.readClusterRuntime(ctx)
	if err != nil {
		return store.Operation{}, err
	}
	plannedDomain := info.domain
	op, _, err := m.svc.ApplyApp(ctx, AppApplyRequest{
		Spec:                    spec,
		Source:                  model.AppSourceConsole,
		ExpectedClusterRevision: expectedClusterRev,
		ExpectedAppRevision:     expectedAppRev,
		Secrets:                 secrets,
		DeleteSecrets:           deleteSecrets,
		PlannedDomain:           &plannedDomain,
		PlannedStorageBackends:  info.storageBackends,
	})
	return op, err
}

func (m *consoleAppManager) RemoveApp(ctx context.Context, ref model.AppRef, expectedClusterRev, expectedAppRev int64) (store.Operation, error) {
	op, _, err := m.svc.RemoveApp(ctx, ref, AppRemoveRequest{
		ExpectedClusterRevision: expectedClusterRev,
		ExpectedAppRevision:     expectedAppRev,
	})
	return op, err
}

func (m *consoleAppManager) ExportApp(ctx context.Context, ref model.AppRef) ([]byte, error) {
	return m.svc.ExportApp(ctx, ref)
}

func (m *consoleAppManager) GetOperation(ctx context.Context, id string) (store.Operation, error) {
	return m.svc.GetOperation(ctx, id)
}
