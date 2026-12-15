package service

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/Tencent/WeKnora/internal/datasource"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/hibiken/asynq"
	"github.com/stretchr/testify/require"
)

type scheduleRecoveryQueue chan *asynq.Task

func (q scheduleRecoveryQueue) Enqueue(task *asynq.Task, _ ...asynq.Option) (*asynq.TaskInfo, error) {
	select {
	case q <- task:
	default:
	}
	return &asynq.TaskInfo{ID: "test-task"}, nil
}

func TestDataSourceScheduleRecovery(t *testing.T) {
	for _, tc := range []struct {
		name, schedule string
		validate       bool
		status         string
		want           int
	}{
		{"validation", "@daily", true, types.DataSourceStatusActive, 1},
		{"sync", "@daily", false, types.DataSourceStatusActive, 1},
		{"manual validation", "", true, types.DataSourceStatusActive, 0},
		{"manual sync", "", false, types.DataSourceStatusActive, 0},
		{"failed sync", "@daily", false, types.DataSourceStatusError, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			f := newSQLiteDataSourceDeleteFixture(t)
			ds := f.ds
			ds.Status, ds.SyncSchedule, ds.Type = types.DataSourceStatusError, tc.schedule, deletedItemConnectorType
			config, err := (&types.DataSourceConfig{Type: ds.Type}).ToJSON()
			require.NoError(t, err)
			ds.Config = config
			require.NoError(t, f.dsRepo.Update(ctx, ds))

			// Restart while the source is in error. Start only loads active sources.
			scheduler := datasource.NewScheduler(f.dsRepo, f.syncLogRepo, kbDeleteTaskEnqueuer{})
			require.NoError(t, scheduler.Start(ctx))
			defer scheduler.Stop()
			require.Zero(t, scheduler.EntryCount())

			registry := datasource.NewConnectorRegistry()
			require.NoError(t, registry.Register(deletedItemConnector{}))
			svc := &DataSourceService{
				dsRepo: f.dsRepo, syncLogRepo: f.syncLogRepo, scheduler: scheduler, connectorRegistry: registry,
			}
			if tc.validate {
				require.NoError(t, svc.ValidateConnection(ctx, ds.ID))
			} else {
				status := types.SyncLogStatusSuccess
				if tc.status == types.DataSourceStatusError {
					status = types.SyncLogStatusFailed
				}
				svc.updateSyncRunResult(ctx, ds, f.runningLog, &types.SyncResult{}, nil, status, "", false)
			}
			current, err := f.dsRepo.FindByID(ctx, ds.ID)
			require.NoError(t, err)
			require.Equal(t, tc.status, current.Status)
			require.Equal(t, tc.want, scheduler.EntryCount())
			require.NoError(t, svc.PauseDataSource(ctx, ds.ID))
			require.Zero(t, scheduler.EntryCount())
		})
	}
}

func TestDataSourceScheduleRecoveryEnqueuesIncrementalSync(t *testing.T) {
	ctx := context.Background()
	f := newSQLiteDataSourceDeleteFixture(t)
	ds := f.ds
	ds.Status, ds.SyncSchedule = types.DataSourceStatusError, "* * * * * *"
	require.NoError(t, f.dsRepo.Update(ctx, ds))
	queue := make(scheduleRecoveryQueue, 1)
	scheduler := datasource.NewScheduler(f.dsRepo, f.syncLogRepo, queue)
	require.NoError(t, scheduler.Start(ctx))
	defer scheduler.Stop()
	svc := &DataSourceService{dsRepo: f.dsRepo, syncLogRepo: f.syncLogRepo, scheduler: scheduler}
	svc.updateSyncRunResult(ctx, ds, f.runningLog, &types.SyncResult{}, nil, types.SyncLogStatusSuccess, "", false)
	select {
	case task := <-queue:
		var job types.DataSourceSyncPayload
		require.NoError(t, json.Unmarshal(task.Payload(), &job))
		require.Equal(t, ds.ID, job.DataSourceID)
		require.Equal(t, ds.TenantID, job.TenantID)
		require.Equal(t, "schedule", job.Trigger)
		require.False(t, job.ForceFull)
	case <-time.After(4 * time.Second):
		t.Fatal("no scheduled task after successful sync")
	}
}
