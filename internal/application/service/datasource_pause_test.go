package service

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/Tencent/WeKnora/internal/datasource"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/hibiken/asynq"
	"github.com/stretchr/testify/require"
)

// Run the hook inside the connector call to exercise stale snapshots without sleeps or races.
type pauseTestConnector struct {
	deletedItemConnector
	hook func() error
}

func (c *pauseTestConnector) Validate(context.Context, *types.DataSourceConfig) error {
	return c.hook()
}

func (c *pauseTestConnector) FetchAll(
	context.Context, *types.DataSourceConfig, []string,
) ([]types.FetchedItem, error) {
	return nil, c.hook()
}

func pauseTestService(
	t *testing.T, f *sqliteDataSourceDeleteFixture, connector *pauseTestConnector,
) *DataSourceService {
	t.Helper()
	f.ds.Type = connector.Type()
	f.ds.Config = types.JSON(`{"type":"test-sync-deletion"}`)
	require.NoError(t, f.dsRepo.Update(t.Context(), f.ds))
	registry := datasource.NewConnectorRegistry()
	require.NoError(t, registry.Register(connector))
	return &DataSourceService{
		dsRepo:            f.dsRepo,
		syncLogRepo:       f.syncLogRepo,
		scheduler:         f.scheduler,
		connectorRegistry: registry,
		kbService: &processSyncKBService{
			kb: &types.KnowledgeBase{ID: f.ds.KnowledgeBaseID, TenantID: f.ds.TenantID},
		},
	}
}

func TestDataSourcePausedValidationDoesNotResume(t *testing.T) {
	f := newSQLiteDataSourceDeleteFixture(t)
	failure := errors.New("temporary connector failure")
	c := &pauseTestConnector{hook: func() error { return failure }}
	svc := pauseTestService(t, f, c)
	ctx := t.Context()
	require.NoError(t, svc.PauseDataSource(ctx, f.ds.ID))
	require.ErrorIs(t, svc.ValidateConnection(ctx, f.ds.ID), failure)
	c.hook = func() error { return nil }
	require.NoError(t, svc.ValidateConnection(ctx, f.ds.ID))
	stored, err := f.dsRepo.FindByID(ctx, f.ds.ID)
	require.NoError(t, err)
	require.Equal(t, types.DataSourceStatusPaused, stored.Status)
	require.Zero(t, f.scheduler.EntryCount())
}

func TestDataSourceValidationOnlyWritesStatusAndError(t *testing.T) {
	f := newSQLiteDataSourceDeleteFixture(t)
	ctx := t.Context()
	failure := errors.New("temporary connector failure")
	c := &pauseTestConnector{hook: func() error { return failure }}
	svc := pauseTestService(t, f, c)
	require.ErrorIs(t, svc.ValidateConnection(ctx, f.ds.ID), failure)
	failed, err := f.dsRepo.FindByID(ctx, f.ds.ID)
	require.NoError(t, err)
	require.Equal(t, types.DataSourceStatusError, failed.Status)
	require.Equal(t, failure.Error(), failed.ErrorMessage)
	c.hook = func() error {
		failed.LastSyncCursor = types.JSON(`{"progress":2}`)
		failed.SyncSchedule = "@daily"
		return f.dsRepo.Update(ctx, failed)
	}
	require.NoError(t, svc.ValidateConnection(ctx, f.ds.ID))
	stored, err := f.dsRepo.FindByID(ctx, f.ds.ID)
	require.NoError(t, err)
	require.Equal(t, types.DataSourceStatusActive, stored.Status)
	require.Empty(t, stored.ErrorMessage)
	require.Equal(t, "@daily", stored.SyncSchedule)
	require.JSONEq(t, `{"progress":2}`, string(stored.LastSyncCursor))
}

type pauseTestQueue struct{ pause func() }

func (q pauseTestQueue) Enqueue(*asynq.Task, ...asynq.Option) (*asynq.TaskInfo, error) {
	q.pause()
	return nil, errors.New("queue unavailable")
}

func TestDataSourcePauseDuringOperation(t *testing.T) {
	for _, op := range []string{
		"validationSuccess", "validationFailure", "fetchFailure", "enqueueFailure", "syncSuccess", "syncFailure",
	} {
		t.Run(op, func(t *testing.T) {
			ctx := t.Context()
			f := newSQLiteDataSourceDeleteFixture(t)
			if op == "validationSuccess" {
				f.ds.Status = types.DataSourceStatusError
			}
			c := &pauseTestConnector{}
			svc := pauseTestService(t, f, c)
			pause := func() { require.NoError(t, svc.PauseDataSource(ctx, f.ds.ID)) }
			failure := errors.New("temporary connector failure")
			c.hook = func() error {
				pause()
				if op == "validationSuccess" {
					return nil
				}
				return failure
			}
			switch op {
			case "validationSuccess":
				require.Error(t, svc.ValidateConnection(ctx, f.ds.ID))
			case "validationFailure":
				require.ErrorIs(t, svc.ValidateConnection(ctx, f.ds.ID), failure)
			case "fetchFailure":
				payload, err := json.Marshal(types.DataSourceSyncPayload{
					TenantID: f.ds.TenantID, DataSourceID: f.ds.ID, SyncLogID: f.runningLog.ID, ForceFull: true,
				})
				require.NoError(t, err)
				require.ErrorIs(t, svc.ProcessSync(ctx, asynq.NewTask(types.TypeDataSourceSync, payload)), failure)
			case "enqueueFailure":
				svc.taskEnqueuer = pauseTestQueue{pause}
				_, err := svc.ManualSync(ctx, f.ds.ID)
				require.ErrorContains(t, err, "queue unavailable")
			case "syncSuccess", "syncFailure":
				pause()
				status := types.SyncLogStatusSuccess
				if op == "syncFailure" {
					status = types.SyncLogStatusFailed
				}
				svc.updateSyncRunResult(ctx, f.ds, f.runningLog, &types.SyncResult{}, nil, status, "", false)
			}
			stored, err := f.dsRepo.FindByID(ctx, f.ds.ID)
			require.NoError(t, err)
			require.Equal(t, types.DataSourceStatusPaused, stored.Status)
			require.Zero(t, f.scheduler.EntryCount())
		})
	}
}

func TestDataSourceStaleSyncCannotUndoResume(t *testing.T) {
	f := newSQLiteDataSourceDeleteFixture(t)
	ctx := t.Context()
	svc := pauseTestService(t, f, &pauseTestConnector{})
	require.NoError(t, svc.PauseDataSource(ctx, f.ds.ID))
	snapshot, err := f.dsRepo.FindByID(ctx, f.ds.ID)
	require.NoError(t, err)
	require.NoError(t, svc.ResumeDataSource(ctx, f.ds.ID))
	svc.updateSyncRunResult(ctx, snapshot, f.runningLog, &types.SyncResult{}, nil, types.SyncLogStatusSuccess, "", true)
	stored, err := f.dsRepo.FindByID(ctx, f.ds.ID)
	require.NoError(t, err)
	require.Equal(t, types.DataSourceStatusActive, stored.Status)
	require.Equal(t, 1, f.scheduler.EntryCount())
}
