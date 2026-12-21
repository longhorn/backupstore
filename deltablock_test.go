package backupstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/spf13/afero"

	"github.com/stretchr/testify/assert"

	lhbackup "github.com/longhorn/go-common-libs/backup"

	"github.com/longhorn/backupstore/types"
	"github.com/longhorn/backupstore/util"
)

const (
	deltaDriverName = "deltamock"
	deltaDriverURL  = "deltamock://localhost"

	deltaVolumeName   = "pvc-delta-1"
	deltaSnapshotName = "snap-2"
	deltaBlockSize    = int64(4096)
)

// deltaMockStoreDriver is an in-memory BackupStoreDriver. It differs from mockStoreDriver in
// list_inspect_test.go in that Write actually persists: CreateDeltaBlockBackup writes the volume
// config, the lock file and the block files and then reads them back within the same call, so a
// no-op Write would not exercise the code under test.
type deltaMockStoreDriver struct {
	fs afero.Fs

	// beforeWrite, when set, runs before every Write, so a test can hold a write back.
	beforeWrite func(path string)
}

func newDeltaMockStoreDriver(t *testing.T) *deltaMockStoreDriver {
	t.Helper()

	m := &deltaMockStoreDriver{fs: afero.NewMemMapFs()}
	if err := RegisterDriver(deltaDriverName, func(destURL string) (BackupStoreDriver, error) {
		return m, nil
	}); err != nil {
		t.Fatalf("failed to register the mock driver: %v", err)
	}
	t.Cleanup(func() {
		_ = unregisterDriver(deltaDriverName)
	})
	return m
}

func (m *deltaMockStoreDriver) Kind() string {
	return deltaDriverName
}

func (m *deltaMockStoreDriver) GetURL() string {
	return deltaDriverURL
}

func (m *deltaMockStoreDriver) FileExists(filePath string) bool {
	exist, err := afero.Exists(m.fs, filePath)
	if err != nil {
		return false
	}
	return exist
}

func (m *deltaMockStoreDriver) FileSize(filePath string) int64 {
	fi, err := m.fs.Stat(filePath)
	if err != nil {
		return -1
	}
	return fi.Size()
}

func (m *deltaMockStoreDriver) FileTime(filePath string) time.Time {
	fi, err := m.fs.Stat(filePath)
	if err != nil {
		return time.Time{}
	}
	return fi.ModTime().UTC()
}

func (m *deltaMockStoreDriver) Remove(path string) error {
	return m.fs.RemoveAll(path)
}

func (m *deltaMockStoreDriver) Read(src string) (io.ReadCloser, error) {
	return m.fs.Open(src)
}

func (m *deltaMockStoreDriver) Write(dst string, rs io.ReadSeeker) error {
	if m.beforeWrite != nil {
		m.beforeWrite(dst)
	}
	if err := m.fs.MkdirAll(filepath.Dir(dst), 0755); err != nil {
		return err
	}
	if _, err := rs.Seek(0, io.SeekStart); err != nil {
		return err
	}
	f, err := m.fs.Create(dst)
	if err != nil {
		return err
	}
	defer func() {
		_ = f.Close()
	}()
	_, err = io.Copy(f, rs)
	return err
}

func (m *deltaMockStoreDriver) List(listPath string) ([]string, error) {
	fis, err := afero.ReadDir(m.fs, listPath)
	if err != nil {
		// Production drivers return an empty list when the prefix or directory is absent.
		if os.IsNotExist(err) {
			return []string{}, nil
		}
		return nil, err
	}

	ret := []string{}
	for _, fi := range fis {
		ret = append(ret, fi.Name())
	}
	return ret, nil
}

func (m *deltaMockStoreDriver) Upload(src, dst string) error {
	return fmt.Errorf("upload is not supported by the mock driver")
}

func (m *deltaMockStoreDriver) Download(src, dst string) error {
	return fmt.Errorf("download is not supported by the mock driver")
}

func (m *deltaMockStoreDriver) seedVolume(t *testing.T, volume *Volume) {
	t.Helper()

	if err := saveVolume(m, volume); err != nil {
		t.Fatalf("failed to seed volume %v: %v", volume.Name, err)
	}
}

func (m *deltaMockStoreDriver) seedBackup(t *testing.T, backup *Backup) {
	t.Helper()

	if err := saveBackup(m, backup); err != nil {
		t.Fatalf("failed to seed backup %v: %v", backup.Name, err)
	}
}

type backupStatus struct {
	snapshotName string
	volumeName   string
	state        string
	progress     int
	url          string
	errMessage   string
}

// mockDeltaOps records what CreateDeltaBlockBackup asks of the volume engine and lets a test
// inject failures at each of the three call sites the function has to recover from.
type mockDeltaOps struct {
	mutex sync.Mutex

	// injected inputs
	localSnapshots map[string]bool
	mappings       *types.Mappings
	openErr        error
	compareErr     error

	// recorded calls
	openCount  int
	closeCount int
	compareIDs []string
	statuses   []backupStatus

	closed     chan struct{}
	closedOnce sync.Once
}

func newMockDeltaOps() *mockDeltaOps {
	return &mockDeltaOps{
		localSnapshots: map[string]bool{deltaSnapshotName: true},
		mappings: &types.Mappings{
			BlockSize: deltaBlockSize,
			Mappings: []types.Mapping{
				{Offset: 0, Size: deltaBlockSize},
				{Offset: 2 * deltaBlockSize, Size: deltaBlockSize},
			},
		},
		compareIDs: []string{},
		statuses:   []backupStatus{},
		closed:     make(chan struct{}),
	}
}

func (ops *mockDeltaOps) HasSnapshot(id, volumeID string) bool {
	ops.mutex.Lock()
	defer ops.mutex.Unlock()
	return ops.localSnapshots[id]
}

func (ops *mockDeltaOps) CompareSnapshot(id, compareID, volumeID string, blockSize int64) (*types.Mappings, error) {
	ops.mutex.Lock()
	ops.compareIDs = append(ops.compareIDs, compareID)
	ops.mutex.Unlock()

	if ops.compareErr != nil {
		return nil, ops.compareErr
	}
	return ops.mappings, nil
}

func (ops *mockDeltaOps) OpenSnapshot(id, volumeID string) error {
	if ops.openErr != nil {
		return ops.openErr
	}

	ops.mutex.Lock()
	defer ops.mutex.Unlock()
	ops.openCount++
	return nil
}

func (ops *mockDeltaOps) ReadSnapshot(id, volumeID string, start int64, data []byte) error {
	// Give every offset distinct content so that each block gets its own checksum, otherwise
	// the backup would deduplicate them into a single block file.
	for i := range data {
		data[i] = byte(start/deltaBlockSize) + 1
	}
	return nil
}

func (ops *mockDeltaOps) CloseSnapshot(id, volumeID string) error {
	ops.mutex.Lock()
	ops.closeCount++
	ops.mutex.Unlock()

	ops.closedOnce.Do(func() { close(ops.closed) })
	return nil
}

func (ops *mockDeltaOps) UpdateBackupStatus(id, volumeID string, backupState string, backupProgress int, backupURL string, errMessage string) error {
	ops.mutex.Lock()
	defer ops.mutex.Unlock()

	ops.statuses = append(ops.statuses, backupStatus{
		snapshotName: id,
		volumeName:   volumeID,
		state:        backupState,
		progress:     backupProgress,
		url:          backupURL,
		errMessage:   errMessage,
	})
	return nil
}

// waitForSnapshotClosed blocks until the snapshot is closed. Closing the snapshot is the very
// last thing the asynchronous backup goroutine does, so this also means every status update has
// already been recorded.
func (ops *mockDeltaOps) waitForSnapshotClosed(t *testing.T) {
	t.Helper()

	select {
	case <-ops.closed:
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for the backup goroutine to close the snapshot")
	}
}

func (ops *mockDeltaOps) getCloseCount() int {
	ops.mutex.Lock()
	defer ops.mutex.Unlock()
	return ops.closeCount
}

func (ops *mockDeltaOps) getOpenCount() int {
	ops.mutex.Lock()
	defer ops.mutex.Unlock()
	return ops.openCount
}

func (ops *mockDeltaOps) getCompareIDs() []string {
	ops.mutex.Lock()
	defer ops.mutex.Unlock()
	return append([]string{}, ops.compareIDs...)
}

func (ops *mockDeltaOps) getStatuses() []backupStatus {
	ops.mutex.Lock()
	defer ops.mutex.Unlock()
	return append([]backupStatus{}, ops.statuses...)
}

func (ops *mockDeltaOps) getLastStatus(t *testing.T) backupStatus {
	t.Helper()

	statuses := ops.getStatuses()
	if len(statuses) == 0 {
		t.Fatal("expected at least one backup status update, got none")
	}
	return statuses[len(statuses)-1]
}

func newDeltaBackupConfig(ops *mockDeltaOps) *DeltaBackupConfig {
	return &DeltaBackupConfig{
		Volume: &Volume{
			Name:              deltaVolumeName,
			Size:              4 * deltaBlockSize,
			CompressionMethod: LEGACY_COMPRESSION_METHOD,
			DataEngine:        string(DataEngineV1),
		},
		Snapshot: &Snapshot{
			Name:        deltaSnapshotName,
			CreatedTime: "2026-08-20T00:00:00Z",
		},
		DestURL:         deltaDriverURL,
		DeltaOps:        ops,
		ConcurrentLimit: 1,
		Parameters: map[string]string{
			lhbackup.LonghornBackupParameterBackupBlockSize: fmt.Sprint(deltaBlockSize),
		},
	}
}

func TestCreateDeltaBlockBackupRejectsInvalidConfig(t *testing.T) {
	testCases := map[string]struct {
		newConfig func(ops *mockDeltaOps) *DeltaBackupConfig

		expectErrorContains string
		// A caller that never gets as far as knowing the block size cannot have its failure
		// reported through the volume engine, so the backup status must stay untouched. Only
		// once the config is usable does a failure have to be reported back as an error state.
		expectStatusUpdate bool
	}{
		"nil config": {
			newConfig: func(ops *mockDeltaOps) *DeltaBackupConfig {
				return nil
			},
			expectErrorContains: "invalid empty config for backup",
		},
		"missing delta block backup operations": {
			newConfig: func(ops *mockDeltaOps) *DeltaBackupConfig {
				config := newDeltaBackupConfig(ops)
				config.DeltaOps = nil
				return config
			},
			expectErrorContains: "missing DeltaBlockBackupOperations",
		},
		"unparsable backup block size": {
			newConfig: func(ops *mockDeltaOps) *DeltaBackupConfig {
				config := newDeltaBackupConfig(ops)
				config.Parameters[lhbackup.LonghornBackupParameterBackupBlockSize] = "not-a-size"
				return config
			},
			expectErrorContains: "invalid block size not-a-size",
		},
		"unsupported destination URL": {
			newConfig: func(ops *mockDeltaOps) *DeltaBackupConfig {
				config := newDeltaBackupConfig(ops)
				config.DestURL = "nosuchdriver://localhost"
				return config
			},
			expectErrorContains: "driver nosuchdriver is not supported",
			expectStatusUpdate:  true,
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			assert := assert.New(t)

			ops := newMockDeltaOps()

			isIncremental, err := CreateDeltaBlockBackup("backup-1", testCase.newConfig(ops))
			assert.Error(err)
			assert.Contains(err.Error(), testCase.expectErrorContains)
			assert.False(isIncremental)

			// The snapshot must never be opened when the config is rejected, otherwise it
			// would stay open forever.
			assert.Equal(0, ops.getOpenCount())

			statuses := ops.getStatuses()
			if !testCase.expectStatusUpdate {
				assert.Empty(statuses)
				return
			}
			assert.Len(statuses, 1)
			assert.Equal(string(types.ProgressStateError), statuses[0].state)
			assert.Equal(deltaVolumeName, statuses[0].volumeName)
			assert.Equal(deltaSnapshotName, statuses[0].snapshotName)
			assert.Contains(statuses[0].errMessage, testCase.expectErrorContains)
		})
	}
}

func TestCreateDeltaBlockBackupCreatesFullBackup(t *testing.T) {
	assert := assert.New(t)

	m := newDeltaMockStoreDriver(t)
	ops := newMockDeltaOps()

	isIncremental, err := CreateDeltaBlockBackup("backup-1", newDeltaBackupConfig(ops))
	assert.NoError(err)
	// A volume that the backupstore has never seen has no last backup to diff against.
	assert.False(isIncremental)

	ops.waitForSnapshotClosed(t)

	// An empty compare ID is what makes the volume engine hand over every allocated block
	// instead of only the changed ones.
	assert.Equal([]string{""}, ops.getCompareIDs())
	// The snapshot has to be released once the backup is done, otherwise the next recurring
	// job cannot purge it.
	assert.Equal(1, ops.getOpenCount())
	assert.Equal(1, ops.getCloseCount())

	// The caller learns where the backup landed only through the final status update.
	lastStatus := ops.getLastStatus(t)
	assert.Equal(EncodeBackupURL("backup-1", deltaVolumeName, deltaDriverURL), lastStatus.url)
	assert.Empty(lastStatus.errMessage)

	backup, err := loadBackup(m, "backup-1", deltaVolumeName)
	assert.NoError(err)
	assert.False(backup.IsIncremental)
	assert.Equal(deltaSnapshotName, backup.SnapshotName)
	assert.Len(backup.Blocks, 2)
	assert.Equal(2*deltaBlockSize, backup.Size)

	// The volume config is what a later backup reads to decide whether it can be incremental.
	volume, err := loadVolume(m, deltaVolumeName)
	assert.NoError(err)
	assert.Equal("backup-1", volume.LastBackupName)
	assert.Equal(int64(2), volume.BlockCount)
}

func TestCreateDeltaBlockBackupCreatesIncrementalBackup(t *testing.T) {
	assert := assert.New(t)

	m := newDeltaMockStoreDriver(t)
	ops := newMockDeltaOps()
	ops.localSnapshots["snap-1"] = true
	// Only the third block changed since snap-1.
	ops.mappings = &types.Mappings{
		BlockSize: deltaBlockSize,
		Mappings:  []types.Mapping{{Offset: 2 * deltaBlockSize, Size: deltaBlockSize}},
	}

	lastBlockChecksum := util.GetChecksum([]byte("block at offset 0"))
	m.seedVolume(t, &Volume{
		Name:              deltaVolumeName,
		Size:              4 * deltaBlockSize,
		CompressionMethod: LEGACY_COMPRESSION_METHOD,
		LastBackupName:    "backup-1",
		BlockCount:        1,
	})
	m.seedBackup(t, &Backup{
		Name:              "backup-1",
		VolumeName:        deltaVolumeName,
		SnapshotName:      "snap-1",
		CreatedTime:       "2026-08-19T00:00:00Z",
		CompressionMethod: LEGACY_COMPRESSION_METHOD,
		Blocks:            []BlockMapping{{Offset: 0, BlockChecksum: lastBlockChecksum}},
	})

	isIncremental, err := CreateDeltaBlockBackup("backup-2", newDeltaBackupConfig(ops))
	assert.NoError(err)
	assert.True(isIncremental)

	ops.waitForSnapshotClosed(t)

	// The last backup's snapshot is the baseline the volume engine diffs against.
	assert.Equal([]string{"snap-1"}, ops.getCompareIDs())

	backup, err := loadBackup(m, "backup-2", deltaVolumeName)
	assert.NoError(err)
	assert.True(backup.IsIncremental)
	// The unchanged block is not re-uploaded but it still has to appear in the new backup,
	// otherwise restoring backup-2 would produce a hole at offset 0.
	assert.Equal([]BlockMapping{
		{Offset: 0, BlockChecksum: lastBlockChecksum},
		{Offset: 2 * deltaBlockSize, BlockChecksum: backup.Blocks[1].BlockChecksum},
	}, backup.Blocks)

	volume, err := loadVolume(m, deltaVolumeName)
	assert.NoError(err)
	assert.Equal("backup-2", volume.LastBackupName)
	// Only the changed block was newly uploaded.
	assert.Equal(int64(2), volume.BlockCount)
}

func TestCreateDeltaBlockBackupFallsBackToFullBackup(t *testing.T) {
	testCases := map[string]struct {
		lastBackup *Backup
		// snapshots the volume engine still holds locally
		localSnapshots []string
		fullBackupMode bool
	}{
		// The metadata is gone from the backupstore, so there is nothing to diff against.
		"last backup config is missing": {
			lastBackup:     nil,
			localSnapshots: []string{deltaSnapshotName, "snap-1"},
		},
		// Diffing a snapshot against itself would produce an empty backup.
		"last backup was taken from the same snapshot": {
			lastBackup: &Backup{
				Name: "backup-1", VolumeName: deltaVolumeName, SnapshotName: deltaSnapshotName,
				CreatedTime: "2026-08-19T00:00:00Z", CompressionMethod: LEGACY_COMPRESSION_METHOD,
			},
			localSnapshots: []string{deltaSnapshotName},
		},
		// Without the baseline snapshot on the node the engine cannot compute a delta.
		"last snapshot no longer exists locally": {
			lastBackup: &Backup{
				Name: "backup-1", VolumeName: deltaVolumeName, SnapshotName: "snap-1",
				CreatedTime: "2026-08-19T00:00:00Z", CompressionMethod: LEGACY_COMPRESSION_METHOD,
			},
			localSnapshots: []string{deltaSnapshotName},
		},
		// The user explicitly asked for a full backup.
		"full backup mode is requested": {
			lastBackup: &Backup{
				Name: "backup-1", VolumeName: deltaVolumeName, SnapshotName: "snap-1",
				CreatedTime: "2026-08-19T00:00:00Z", CompressionMethod: LEGACY_COMPRESSION_METHOD,
			},
			localSnapshots: []string{deltaSnapshotName, "snap-1"},
			fullBackupMode: true,
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			assert := assert.New(t)

			m := newDeltaMockStoreDriver(t)
			ops := newMockDeltaOps()
			ops.localSnapshots = map[string]bool{}
			for _, snapshot := range testCase.localSnapshots {
				ops.localSnapshots[snapshot] = true
			}

			m.seedVolume(t, &Volume{
				Name:              deltaVolumeName,
				Size:              4 * deltaBlockSize,
				CompressionMethod: LEGACY_COMPRESSION_METHOD,
				LastBackupName:    "backup-1",
			})
			if testCase.lastBackup != nil {
				m.seedBackup(t, testCase.lastBackup)
			}

			config := newDeltaBackupConfig(ops)
			if testCase.fullBackupMode {
				config.Parameters[lhbackup.LonghornBackupParameterBackupMode] = string(lhbackup.LonghornBackupModeFull)
			}

			isIncremental, err := CreateDeltaBlockBackup("backup-2", config)
			assert.NoError(err)
			assert.False(isIncremental)

			ops.waitForSnapshotClosed(t)

			// Falling back means diffing against nothing, not failing the backup.
			assert.Equal([]string{""}, ops.getCompareIDs())

			backup, err := loadBackup(m, "backup-2", deltaVolumeName)
			assert.NoError(err)
			assert.False(backup.IsIncremental)
			assert.Len(backup.Blocks, 2)
		})
	}
}

func TestCreateDeltaBlockBackupReportsOpenSnapshotFailure(t *testing.T) {
	assert := assert.New(t)

	newDeltaMockStoreDriver(t)
	ops := newMockDeltaOps()
	ops.openErr = fmt.Errorf("engine is not running")

	isIncremental, err := CreateDeltaBlockBackup("backup-1", newDeltaBackupConfig(ops))
	assert.Error(err)
	assert.Contains(err.Error(), "engine is not running")
	assert.False(isIncremental)

	// Nothing was opened, so nothing may be closed.
	assert.Equal(0, ops.getCloseCount())
	assert.Empty(ops.getCompareIDs())

	lastStatus := ops.getLastStatus(t)
	assert.Equal(string(types.ProgressStateError), lastStatus.state)
	assert.Contains(lastStatus.errMessage, "engine is not running")
}

func TestCreateDeltaBlockBackupClosesSnapshotOnCompareFailure(t *testing.T) {
	assert := assert.New(t)

	newDeltaMockStoreDriver(t)
	ops := newMockDeltaOps()
	ops.compareErr = fmt.Errorf("failed to compare snapshots")

	isIncremental, err := CreateDeltaBlockBackup("backup-1", newDeltaBackupConfig(ops))
	assert.Error(err)
	assert.Contains(err.Error(), "failed to compare snapshots")
	assert.False(isIncremental)

	// The snapshot was opened before the comparison, so a failed comparison must release it
	// instead of leaving it open for the lifetime of the process.
	assert.Equal(1, ops.getOpenCount())
	assert.Equal(1, ops.getCloseCount())

	lastStatus := ops.getLastStatus(t)
	assert.Equal(string(types.ProgressStateError), lastStatus.state)
	assert.Contains(lastStatus.errMessage, "failed to compare snapshots")
}

func TestCreateDeltaBlockBackupReportsLoadVolumeFailure(t *testing.T) {
	assert := assert.New(t)

	m := newDeltaMockStoreDriver(t)
	ops := newMockDeltaOps()

	// A corrupt volume config makes addVolume a no-op (the file exists) and loadVolume fail.
	if err := afero.WriteFile(m.fs, getVolumeFilePath(deltaVolumeName), []byte("{not json"), 0644); err != nil {
		t.Fatalf("failed to seed a corrupt volume config: %v", err)
	}

	isIncremental, err := CreateDeltaBlockBackup("backup-1", newDeltaBackupConfig(ops))
	assert.Error(err)
	assert.False(isIncremental)
	assert.Equal(0, ops.getOpenCount())

	// The deferred status update dereferences the volume, so a failed load must not replace
	// the volume of the config with the nil that loadVolume returns alongside the error.
	lastStatus := ops.getLastStatus(t)
	assert.Equal(deltaVolumeName, lastStatus.volumeName)
	assert.Equal(deltaSnapshotName, lastStatus.snapshotName)
	assert.Equal(string(types.ProgressStateError), lastStatus.state)
}

// restoreStatus records one UpdateRestoreStatus call.
type restoreStatus struct {
	progress int
	err      error
}

// isTerminalRestoreStatus mirrors how the engines read a status: an error, or
// PROGRESS_PERCENTAGE_BACKUP_TOTAL, ends the restore. Everything else is per-block progress.
func isTerminalRestoreStatus(restoreProgress int, err error) bool {
	return err != nil || restoreProgress == PROGRESS_PERCENTAGE_BACKUP_TOTAL
}

// mockRestoreOps restores into a regular file and lets a test inject a failure into
// CloseVolumeDev, which is where the volume engine flushes the restored data to the device.
type mockRestoreOps struct {
	mutex sync.Mutex

	// injected inputs
	closeErr error

	// recorded calls
	closeCount int

	// terminalStatus holds the first status for which isTerminalRestoreStatus is true. The
	// restore goroutine reports it after CloseVolumeDev. When the restore fails early, workers
	// that are still finishing may report per-block progress after it, so the last recorded
	// status cannot be used.
	terminalStatus         restoreStatus
	terminalStatusReported chan struct{}

	stopChan chan struct{}
}

var _ DeltaRestoreOperations = new(mockRestoreOps)

func newMockRestoreOps() *mockRestoreOps {
	return &mockRestoreOps{
		terminalStatusReported: make(chan struct{}),
		stopChan:               make(chan struct{}),
	}
}

func (ops *mockRestoreOps) OpenVolumeDev(volDevName string) (*os.File, string, error) {
	volDev, err := os.Create(volDevName)
	return volDev, volDevName, err
}

func (ops *mockRestoreOps) CloseVolumeDev(volDev *os.File) error {
	ops.mutex.Lock()
	ops.closeCount++
	ops.mutex.Unlock()

	if err := volDev.Close(); err != nil {
		return err
	}
	return ops.closeErr
}

func (ops *mockRestoreOps) UpdateRestoreStatus(snapshot string, restoreProgress int, err error) {
	if !isTerminalRestoreStatus(restoreProgress, err) {
		return
	}

	ops.mutex.Lock()
	defer ops.mutex.Unlock()

	select {
	case <-ops.terminalStatusReported:
		return
	default:
	}
	ops.terminalStatus = restoreStatus{progress: restoreProgress, err: err}
	close(ops.terminalStatusReported)
}

func (ops *mockRestoreOps) Stop() {
	close(ops.stopChan)
}

func (ops *mockRestoreOps) GetStopChan() chan struct{} {
	return ops.stopChan
}

func (ops *mockRestoreOps) getCloseCount() int {
	ops.mutex.Lock()
	defer ops.mutex.Unlock()
	return ops.closeCount
}

// waitForTerminalStatus blocks until the restore goroutine reports a status the engines treat as
// terminal and returns it.
func (ops *mockRestoreOps) waitForTerminalStatus(t *testing.T) restoreStatus {
	t.Helper()

	select {
	case <-ops.terminalStatusReported:
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for the restore goroutine to report a terminal status")
	}

	ops.mutex.Lock()
	defer ops.mutex.Unlock()
	return ops.terminalStatus
}

// seedFullBackup runs a full backup through the mock driver and returns its backup URL, so that
// a restore test has real block files to read back.
func seedFullBackup(t *testing.T, backupName string) string {
	t.Helper()

	ops := newMockDeltaOps()
	return createSeedBackup(t, backupName, ops, newDeltaBackupConfig(ops))
}

// seedFullBackupWithBlocks is seedFullBackup with a backup of blockCount distinct blocks, for
// tests that need the restore to hold more blocks than the bounded block channel can buffer.
func seedFullBackupWithBlocks(t *testing.T, backupName string, blockCount int) string {
	t.Helper()

	ops := newMockDeltaOps()
	ops.mappings = &types.Mappings{BlockSize: deltaBlockSize}
	for i := 0; i < blockCount; i++ {
		ops.mappings.Mappings = append(ops.mappings.Mappings, types.Mapping{
			Offset: int64(i) * deltaBlockSize,
			Size:   deltaBlockSize,
		})
	}
	config := newDeltaBackupConfig(ops)
	config.Volume.Size = int64(blockCount) * deltaBlockSize
	return createSeedBackup(t, backupName, ops, config)
}

func createSeedBackup(t *testing.T, backupName string, ops *mockDeltaOps, config *DeltaBackupConfig) string {
	t.Helper()

	if _, err := CreateDeltaBlockBackup(backupName, config); err != nil {
		t.Fatalf("failed to seed backup %v: %v", backupName, err)
	}
	ops.waitForSnapshotClosed(t)

	lastStatus := ops.getLastStatus(t)
	if lastStatus.errMessage != "" {
		t.Fatalf("failed to seed backup %v: %v", backupName, lastStatus.errMessage)
	}
	return lastStatus.url
}

func newDeltaRestoreConfig(t *testing.T, backupURL string, ops *mockRestoreOps) *DeltaRestoreConfig {
	t.Helper()

	return &DeltaRestoreConfig{
		BackupURL:       backupURL,
		DeltaOps:        ops,
		Filename:        filepath.Join(t.TempDir(), "restore.img"),
		ConcurrentLimit: 1,
	}
}

func TestRestoreDeltaBlockBackupReportsCompletion(t *testing.T) {
	assert := assert.New(t)

	newDeltaMockStoreDriver(t)
	backupURL := seedFullBackup(t, "backup-1")

	ops := newMockRestoreOps()
	err := RestoreDeltaBlockBackup(context.Background(), newDeltaRestoreConfig(t, backupURL, ops))
	assert.NoError(err)

	finalStatus := ops.waitForTerminalStatus(t)
	assert.Equal(PROGRESS_PERCENTAGE_BACKUP_TOTAL, finalStatus.progress)
	assert.NoError(finalStatus.err)
	assert.Equal(1, ops.getCloseCount())
}

func TestRestoreDeltaBlockBackupReportsCloseVolumeDevFailure(t *testing.T) {
	assert := assert.New(t)

	newDeltaMockStoreDriver(t)
	backupURL := seedFullBackup(t, "backup-1")

	ops := newMockRestoreOps()
	ops.closeErr = errors.New("sync failed: input/output error")
	err := RestoreDeltaBlockBackup(context.Background(), newDeltaRestoreConfig(t, backupURL, ops))
	assert.NoError(err)

	// Every block was written, but the flush at close failed and the data may not have reached the
	// device. The restore must be reported as failed, and progress must stay below
	// PROGRESS_PERCENTAGE_BACKUP_TOTAL because the engines read that value as success.
	finalStatus := ops.waitForTerminalStatus(t)
	assert.Equal(PROGRESS_PERCENTAGE_BACKUP_SNAPSHOT, finalStatus.progress)
	assert.ErrorIs(finalStatus.err, ops.closeErr)
	assert.Contains(finalStatus.err.Error(), "failed to close volume device")
}

func TestRestoreDeltaBlockBackupFailsFastOnMissingBlock(t *testing.T) {
	assert := assert.New(t)

	driver := newDeltaMockStoreDriver(t)
	backupURL := seedFullBackup(t, "backup-1")

	removedBlocks := 0
	err := afero.Walk(driver.fs, getBlockPath(deltaVolumeName), func(path string, info fs.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if !info.IsDir() && filepath.Ext(path) == BLK_SUFFIX {
			removedBlocks++
			return driver.fs.Remove(path)
		}
		return nil
	})
	assert.NoError(err)
	assert.Positive(removedBlocks)

	ops := newMockRestoreOps()
	err = RestoreDeltaBlockBackup(context.Background(), newDeltaRestoreConfig(t, backupURL, ops))
	assert.NoError(err)

	// A missing block is not retried: retrying it with the full backoff takes
	// minutes, far longer than waitForTerminalStatus waits. The restore is
	// reported as failed, not as cancelled, so the engines do not restart it
	// as if it had been interrupted.
	finalStatus := ops.waitForTerminalStatus(t)
	if !assert.ErrorIs(finalStatus.err, fs.ErrNotExist) {
		return
	}
	assert.NotContains(finalStatus.err.Error(), types.ErrorMsgRestoreCancelled)
	assert.Less(finalStatus.progress, PROGRESS_PERCENTAGE_BACKUP_TOTAL)
}

func TestRestoreDeltaBlockBackupReportsCancellation(t *testing.T) {
	// A ctx ends in one of two ways, and the engines must see the same cancellation message for
	// both.
	testCases := map[string]func(t *testing.T) context.Context{
		"canceled": func(t *testing.T) context.Context {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			return ctx
		},
		"deadline exceeded": func(t *testing.T) context.Context {
			ctx, cancel := context.WithDeadline(context.Background(), time.Now())
			t.Cleanup(cancel)
			return ctx
		},
	}

	for testName, newEndedContext := range testCases {
		t.Run(testName, func(t *testing.T) {
			assert := assert.New(t)

			newDeltaMockStoreDriver(t)
			backupURL := seedFullBackup(t, "backup-1")

			// End the ctx before the restore goroutine starts so that it is the first thing the
			// goroutine sees. Whether a worker or the error channel merger observes ctx.Done() first
			// is not deterministic, so the outcome must be the same either way.
			ctx := newEndedContext(t)

			ops := newMockRestoreOps()
			err := RestoreDeltaBlockBackup(ctx, newDeltaRestoreConfig(t, backupURL, ops))
			assert.NoError(err)

			// The engines distinguish a cancelled restore, which they restart later, from a failed
			// one by this message prefix. Progress must stay below PROGRESS_PERCENTAGE_BACKUP_TOTAL.
			finalStatus := ops.waitForTerminalStatus(t)
			assert.Error(finalStatus.err)
			assert.Contains(finalStatus.err.Error(), types.ErrorMsgRestoreCancelled)
			assert.Less(finalStatus.progress, PROGRESS_PERCENTAGE_BACKUP_TOTAL)
		})
	}
}

func TestRestoreDeltaBlockBackupEndsProducerWhenStopped(t *testing.T) {
	assert := assert.New(t)

	newDeltaMockStoreDriver(t)

	// More blocks than the block channel buffers, so that the producer is blocked on a send once
	// the worker stops reading.
	backupURL := seedFullBackupWithBlocks(t, "backup-1", 32)

	// The v1 engine aborts a restore through Stop and never cancels the ctx it passes in. The
	// restore must still end every goroutine it started, so stop it before it begins and keep the
	// ctx alive for the whole test.
	ops := newMockRestoreOps()
	ops.Stop()

	goroutinesBefore := runtime.NumGoroutine()
	err := RestoreDeltaBlockBackup(context.Background(), newDeltaRestoreConfig(t, backupURL, ops))
	assert.NoError(err)

	finalStatus := ops.waitForTerminalStatus(t)
	assert.Error(finalStatus.err)
	assert.Contains(finalStatus.err.Error(), types.ErrorMsgRestoreCancelled)

	// Polled inline on purpose: assert.Eventually runs its condition in a goroutine of its own,
	// which would keep the count above the baseline.
	deadline := time.Now().Add(10 * time.Second)
	for runtime.NumGoroutine() > goroutinesBefore {
		if time.Now().After(deadline) {
			t.Fatalf("the restore left goroutines behind after it was stopped: %d before, %d now",
				goroutinesBefore, runtime.NumGoroutine())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestGetProgress(t *testing.T) {
	assert := assert.New(t)

	// Per-block progress must never decrease and must end exactly at PROGRESS_PERCENTAGE_BACKUP_SNAPSHOT.
	// The engines treat PROGRESS_PERCENTAGE_BACKUP_TOTAL as the terminal state, so only the final
	// status update may report it.
	for _, totalBlocks := range []int64{1, 2, 16, 19, 20, 1000} {
		assert.Equal(0, getProgress(totalBlocks, 0), "totalBlocks=%d", totalBlocks)
		assert.Equal(PROGRESS_PERCENTAGE_BACKUP_SNAPSHOT, getProgress(totalBlocks, totalBlocks), "totalBlocks=%d", totalBlocks)

		previous := 0
		for processedBlocks := int64(1); processedBlocks <= totalBlocks; processedBlocks++ {
			current := getProgress(totalBlocks, processedBlocks)
			assert.GreaterOrEqual(current, previous, "totalBlocks=%d processedBlocks=%d", totalBlocks, processedBlocks)
			assert.LessOrEqual(current, PROGRESS_PERCENTAGE_BACKUP_SNAPSHOT, "totalBlocks=%d processedBlocks=%d", totalBlocks, processedBlocks)
			previous = current
		}
	}
}

func TestRestoreBlockProducersStopOnContextCancel(t *testing.T) {
	assert := assert.New(t)

	// More blocks than the channel buffer, and no consumer: the producer
	// fills the buffer and then blocks on the next send, which is the state
	// a producer is left in when the restore workers stop reading.
	backup := &Backup{Blocks: make([]BlockMapping, 32)}
	lastBackup := &Backup{}

	for name, populate := range map[string]func(ctx context.Context) <-chan *Block{
		"full": func(ctx context.Context) <-chan *Block {
			blockChan, _ := populateBlocksForFullRestore(ctx, nil, backup)
			return blockChan
		},
		"incremental": func(ctx context.Context) <-chan *Block {
			blockChan, _ := populateBlocksForIncrementalRestore(ctx, nil, lastBackup, backup)
			return blockChan
		},
	} {
		ctx, cancel := context.WithCancel(context.Background())
		blockChan := populate(ctx)

		for i := 0; len(blockChan) < cap(blockChan) && i < 5000; i++ {
			time.Sleep(time.Millisecond)
		}
		assert.Equal(cap(blockChan), len(blockChan), name)

		cancel()

		// The canceled producer must exit and close the channel. Drain the
		// buffered blocks to observe the close.
		deadline := time.After(5 * time.Second)
		for open := true; open; {
			select {
			case _, ok := <-blockChan:
				open = ok
			case <-deadline:
				t.Fatalf("%s: the block producer did not exit after the context was canceled", name)
			}
		}
	}
}

func TestEncryptedDeltaBlockBackupRoundTrip(t *testing.T) {
	assert := assert.New(t)

	driver := newDeltaMockStoreDriver(t)
	cfg := newTestEncryptionConfig(t, "secret-a")
	ops := newMockDeltaOps()
	config := newDeltaBackupConfig(ops)
	config.Encryption = cfg

	_, err := CreateDeltaBlockBackup("backup-enc", config)
	assert.NoError(err)
	ops.waitForSnapshotClosed(t)
	assert.Empty(ops.getLastStatus(t).errMessage)

	volume, err := loadVolume(driver, deltaVolumeName)
	assert.NoError(err)
	assert.Equal("secret-a", volume.Encryption.SecretName())
	backup, err := loadBackup(driver, "backup-enc", deltaVolumeName)
	assert.NoError(err)
	assert.Equal("secret-a", backup.Encryption.SecretName())
	assert.Len(backup.Blocks, 2)

	plaintext := bytes.Repeat([]byte{1}, int(deltaBlockSize))
	var blockPath string
	err = afero.Walk(driver.fs, getBlockPath(deltaVolumeName), func(path string, info fs.FileInfo, walkErr error) error {
		if walkErr != nil || info.IsDir() || filepath.Ext(path) != BLK_SUFFIX {
			return walkErr
		}
		stored, readErr := afero.ReadFile(driver.fs, path)
		if readErr != nil {
			return readErr
		}
		assert.NotEqual(plaintext, stored, "stored block is still plaintext")
		if blockPath == "" {
			blockPath = path
		}
		return nil
	})
	assert.NoError(err)
	assert.NotEmpty(blockPath)

	backupURL := EncodeBackupURL("backup-enc", deltaVolumeName, deltaDriverURL)
	restoreOps := newMockRestoreOps()
	restoreConfig := newDeltaRestoreConfig(t, backupURL, restoreOps)
	restoreConfig.Encryption = cfg
	assert.NoError(RestoreDeltaBlockBackup(context.Background(), restoreConfig))
	finalStatus := restoreOps.waitForTerminalStatus(t)
	assert.NoError(finalStatus.err)
	restored, err := os.ReadFile(restoreConfig.Filename)
	assert.NoError(err)
	assert.Equal(plaintext, restored[:deltaBlockSize])

	missingKey := newMockRestoreOps()
	missingConfig := newDeltaRestoreConfig(t, backupURL, missingKey)
	err = RestoreDeltaBlockBackup(context.Background(), missingConfig)
	assert.ErrorContains(err, `required backup encryption secret "secret-a" is unavailable`)

	stored, err := afero.ReadFile(driver.fs, blockPath)
	assert.NoError(err)
	stored[0] ^= 0x01
	assert.NoError(afero.WriteFile(driver.fs, blockPath, stored, 0644))
	tampered := newMockRestoreOps()
	tamperedConfig := newDeltaRestoreConfig(t, backupURL, tampered)
	tamperedConfig.Encryption = cfg
	assert.NoError(RestoreDeltaBlockBackup(context.Background(), tamperedConfig))
	tamperedStatus := tampered.waitForTerminalStatus(t)
	assert.ErrorIs(tamperedStatus.err, ErrBackupDecryptionFailed)

	ops2 := newMockDeltaOps()
	ops2.localSnapshots[deltaSnapshotName] = true
	ops2.mappings = &types.Mappings{
		BlockSize: deltaBlockSize,
		Mappings:  []types.Mapping{{Offset: 2 * deltaBlockSize, Size: deltaBlockSize}},
	}
	config2 := newDeltaBackupConfig(ops2)
	config2.Snapshot = &Snapshot{Name: "snap-3", CreatedTime: "2026-08-21T00:00:00Z"}
	config2.Encryption = cfg
	incremental, err := CreateDeltaBlockBackup("backup-enc-2", config2)
	assert.NoError(err)
	assert.True(incremental)
	ops2.waitForSnapshotClosed(t)
	assert.Empty(ops2.getLastStatus(t).errMessage)
	backup2, err := loadBackup(driver, "backup-enc-2", deltaVolumeName)
	assert.NoError(err)
	assert.Equal("secret-a", backup2.Encryption.SecretName())
	assert.Equal(backup.Blocks[0].BlockChecksum, backup2.Blocks[0].BlockChecksum)
}

// Two first backups of the same volume run at the same time: both read volume.cfg before
// either records the encryption state, and both write encryption/key.json. Every block they
// write or reuse must still decrypt with the key that ends up in key.json.
func TestConcurrentFirstEncryptedBackupsRestore(t *testing.T) {
	assert := assert.New(t)

	driver := newDeltaMockStoreDriver(t)
	cfg := newTestEncryptionConfig(t, "secret-a")

	// Hold each key.json write until both backups reach it, so neither sees the other's key.
	keyFile := getEncryptionKeyFilePath(deltaVolumeName)
	var arrived sync.WaitGroup
	arrived.Add(2)
	var keyWrites atomic.Int32
	driver.beforeWrite = func(path string) {
		if path != keyFile || keyWrites.Add(1) > 2 {
			return
		}
		arrived.Done()
		arrived.Wait()
	}

	backups := []struct {
		name     string
		snapshot string
		offsets  []int64
	}{
		{name: "backup-a", snapshot: "snap-a", offsets: []int64{0, 2}},
		{name: "backup-b", snapshot: "snap-b", offsets: []int64{0, 3}}, // block 0 is shared
	}
	opsList := make([]*mockDeltaOps, len(backups))
	errs := make([]error, len(backups))
	var started sync.WaitGroup
	for i, b := range backups {
		ops := newMockDeltaOps()
		ops.localSnapshots = map[string]bool{b.snapshot: true}
		ops.mappings = &types.Mappings{BlockSize: deltaBlockSize}
		for _, off := range b.offsets {
			ops.mappings.Mappings = append(ops.mappings.Mappings, types.Mapping{Offset: off * deltaBlockSize, Size: deltaBlockSize})
		}
		config := newDeltaBackupConfig(ops)
		config.Snapshot = &Snapshot{Name: b.snapshot, CreatedTime: "2026-08-20T00:00:00Z"}
		config.Encryption = cfg
		opsList[i] = ops

		started.Add(1)
		go func(i int, name string, config *DeltaBackupConfig) {
			defer started.Done()
			_, errs[i] = CreateDeltaBlockBackup(name, config)
		}(i, b.name, config)
	}
	started.Wait()
	assert.Equal(int32(2), keyWrites.Load(), "both backups must write key.json")

	for i, b := range backups {
		if !assert.NoError(errs[i], b.name) {
			continue
		}
		opsList[i].waitForSnapshotClosed(t)
		assert.Empty(opsList[i].getLastStatus(t).errMessage, b.name)
	}

	for _, b := range backups {
		restoreOps := newMockRestoreOps()
		restoreConfig := newDeltaRestoreConfig(t, EncodeBackupURL(b.name, deltaVolumeName, deltaDriverURL), restoreOps)
		restoreConfig.Encryption = cfg
		if !assert.NoError(RestoreDeltaBlockBackup(context.Background(), restoreConfig), b.name) {
			continue
		}
		if !assert.NoError(restoreOps.waitForTerminalStatus(t).err, b.name) {
			continue
		}
		restored, err := os.ReadFile(restoreConfig.Filename)
		assert.NoError(err)
		for _, off := range b.offsets {
			want := bytes.Repeat([]byte{byte(off) + 1}, int(deltaBlockSize))
			assert.Equal(want, restored[off*deltaBlockSize:(off+1)*deltaBlockSize], "%s: block %d", b.name, off)
		}
	}
}
