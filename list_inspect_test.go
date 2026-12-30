package backupstore

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/spf13/afero"

	"github.com/stretchr/testify/assert"
)

const (
	mockDriverName = "mock"
	mockDriverURL  = "mock://localhost"
)

type mockStoreDriver struct {
	fs      afero.Fs
	delay   time.Duration
	destURL string
}

func (m *mockStoreDriver) Init() {
	m.fs = afero.NewMemMapFs()
	m.destURL = mockDriverURL

	RegisterDriver(mockDriverName, func(destURL string) (BackupStoreDriver, error) { // nolint:errcheck
		m.fs.MkdirAll(filepath.Join(backupstoreBase, VOLUME_DIRECTORY), 0755) // nolint:errcheck
		return m, nil
	})
}

func (m *mockStoreDriver) uninstall() {
	m.fs.RemoveAll("/")              // nolint:errcheck
	unregisterDriver(mockDriverName) // nolint:errcheck
}

func (m *mockStoreDriver) Kind() string {
	return mockDriverName
}

func (m *mockStoreDriver) GetURL() string {
	return m.destURL
}

func (m *mockStoreDriver) List(listPath string) ([]string, error) {
	defer time.Sleep(m.delay)

	fis, err := afero.ReadDir(m.fs, listPath)
	if err != nil {
		// Production drivers return an empty list when the path does not exist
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

func (m *mockStoreDriver) FileExists(filePath string) bool {
	exist, err := afero.Exists(m.fs, filePath)
	if err != nil {
		return false
	}
	return exist
}

func (m *mockStoreDriver) FileSize(filePath string) int64 {
	fi, err := m.fs.Stat(filePath)
	if err != nil {
		return -1
	}
	return fi.Size()
}

func (m *mockStoreDriver) FileTime(filePath string) time.Time {
	fi, err := m.fs.Stat(filePath)
	if err != nil {
		return time.Now()
	}
	return fi.ModTime()
}

func (m *mockStoreDriver) Remove(path string) error {
	return m.fs.Remove(path)
}

func (m *mockStoreDriver) Read(src string) (io.ReadCloser, error) {
	defer time.Sleep(m.delay)

	file, err := m.fs.Open(src)
	if err != nil {
		return nil, err
	}
	return file, nil
}

func (m *mockStoreDriver) Write(dst string, rs io.ReadSeeker) error {
	return nil
}

func (m *mockStoreDriver) Upload(src, dst string) error {
	return nil
}

func (m *mockStoreDriver) Download(src, dst string) error {
	return nil
}

func TestListBackupVolumeNames(t *testing.T) {
	assert := assert.New(t)

	m := &mockStoreDriver{delay: time.Millisecond}
	m.Init()
	defer m.uninstall()

	// list folder backupstore/volumes/
	volumeInfo, err := List("", mockDriverURL, true)
	assert.NoError(err)
	assert.Equal(0, len(volumeInfo))

	// create pvc-1 folder and config
	err = m.fs.MkdirAll(getVolumePath("pvc-1"), 0755)
	assert.NoError(err)
	err = afero.WriteFile(m.fs, getVolumeFilePath("pvc-1"), []byte(`{"Name":"pvc-1"}`), 0644)
	assert.NoError(err)

	// create pvc-2 folder with a backup but without config
	err = m.fs.MkdirAll(getBackupPath("pvc-2"), 0755)
	assert.NoError(err)
	err = afero.WriteFile(m.fs, getBackupConfigPath("backup-1", "pvc-2"), []byte(`{}`), 0644)
	assert.NoError(err)

	// list backup volume names
	volumeInfo, err = List("", mockDriverURL, true)
	assert.NoError(err)
	assert.Equal(2, len(volumeInfo))
	assert.Equal(0, len(volumeInfo["pvc-1"].Messages))
	assert.Equal(1, len(volumeInfo["pvc-2"].Messages))
}

// faultyStoreDriver fails to find config files, or to list one of the paths
type faultyStoreDriver struct {
	*mockStoreDriver
	noFiles      bool
	listFailPath string
}

func (f *faultyStoreDriver) FileExists(filePath string) bool {
	return !f.noFiles && f.mockStoreDriver.FileExists(filePath)
}

func (f *faultyStoreDriver) List(listPath string) ([]string, error) {
	if listPath == f.listFailPath {
		return nil, fmt.Errorf("failed to list %v", listPath)
	}
	return f.mockStoreDriver.List(listPath)
}

func TestListDeletedVolumeLeftover(t *testing.T) {
	assert := assert.New(t)

	m := &mockStoreDriver{}
	m.Init()
	defer m.uninstall()

	// pvc-1 has neither config nor backups, as during the removal of a volume
	err := m.fs.MkdirAll(getVolumePath("pvc-1"), 0755)
	assert.NoError(err)

	// it is skipped when listing all volumes
	for _, volumeOnly := range []bool{true, false} {
		volumeInfo, err := List("", mockDriverURL, volumeOnly)
		assert.NoError(err)
		assert.Empty(volumeInfo)
	}

	// it is still reported when requested by name
	volumeInfo, err := List("pvc-1", mockDriverURL, false)
	assert.NoError(err)
	assert.Equal(1, len(volumeInfo["pvc-1"].Messages))

	// it is reported if the backups cannot be listed
	driver := &faultyStoreDriver{mockStoreDriver: m, listFailPath: getBackupPath("pvc-1")}
	info, err := addListVolume(driver, "pvc-1", true, true)
	assert.NoError(err)
	assert.Equal(1, len(info.Messages))

	// a volume whose config is listed but cannot be checked is not a leftover
	err = afero.WriteFile(m.fs, getVolumeFilePath("pvc-1"), []byte(`{"Name":"pvc-1"}`), 0644)
	assert.NoError(err)
	driver = &faultyStoreDriver{mockStoreDriver: m, noFiles: true}
	info, err = addListVolume(driver, "pvc-1", true, true)
	assert.NoError(err)
	assert.Equal(1, len(info.Messages))
}

func TestListBackupVolumeBackups(t *testing.T) {
	assert := assert.New(t)

	m := &mockStoreDriver{delay: time.Millisecond}
	m.Init()
	defer m.uninstall()

	// create pvc-1 folder
	err := m.fs.MkdirAll(getVolumePath("pvc-1"), 0755)
	assert.NoError(err)

	// list pvc-1 without config
	volumeInfo, err := List("pvc-1", mockDriverURL, false)
	assert.NoError(err)
	assert.Equal(1, len(volumeInfo["pvc-1"].Messages))

	// create pvc-1 config
	err = afero.WriteFile(m.fs, getVolumeFilePath("pvc-1"), []byte(`{"Name":"pvc-1"}`), 0644)
	assert.NoError(err)

	// create backups folder
	err = m.fs.MkdirAll(getBackupPath("pvc-1"), 0755)
	assert.NoError(err)

	// create 100 backups config
	for i := 1; i <= 100; i++ {
		backup := fmt.Sprintf("backup-%d", i)
		err = afero.WriteFile(m.fs, getBackupConfigPath(backup, "pvc-1"),
			[]byte(fmt.Sprintf(`{"Name":"%s","CreatedTime":"%s"}`, backup, time.Now().String())), 0644)
		assert.NoError(err)
	}

	volumeInfo, err = List("pvc-1", mockDriverURL, false)
	assert.NoError(err)
	assert.Equal(1, len(volumeInfo))
	assert.Equal(0, len(volumeInfo["pvc-1"].Messages))
	assert.Equal(100, len(volumeInfo["pvc-1"].Backups))
}

func TestInspectVolume(t *testing.T) {
	assert := assert.New(t)

	m := &mockStoreDriver{delay: time.Millisecond}
	m.Init()
	defer m.uninstall()

	// create pvc-1 folder and config
	err := m.fs.MkdirAll(getVolumePath("pvc-1"), 0755)
	assert.NoError(err)

	volumeURL := EncodeBackupURL("", "pvc-1", mockDriverURL)
	volumeInfo, err := InspectVolume(volumeURL)
	assert.Error(err)
	assert.Nil(volumeInfo)

	// create pvc-1 config
	err = afero.WriteFile(m.fs, getVolumeFilePath("pvc-1"),
		[]byte(`{"Name":"pvc-1","Size":"2147483648","CreatedTime":"2021-05-12T00:52:01Z","LastBackupName":"backup-3","LastBackupAt":"2021-05-17T05:31:01Z"}`), 0644)
	assert.NoError(err)

	// inspect backup volume config
	volumeURL = EncodeBackupURL("", "pvc-1", mockDriverURL)
	volumeInfo, err = InspectVolume(volumeURL)
	assert.NoError(err)
	assert.Equal(volumeInfo.Name, "pvc-1")
	assert.Equal(volumeInfo.Size, int64(2147483648))
	assert.Equal(volumeInfo.Created, "2021-05-12T00:52:01Z")
	assert.Equal(volumeInfo.LastBackupName, "backup-3")
	assert.Equal(volumeInfo.LastBackupAt, "2021-05-17T05:31:01Z")
}

func TestInspectBackup(t *testing.T) {
	assert := assert.New(t)

	m := &mockStoreDriver{delay: time.Millisecond}
	m.Init()
	defer m.uninstall()

	// create pvc-1 folder and config
	err := m.fs.MkdirAll(getVolumePath("pvc-1"), 0755)
	assert.NoError(err)

	backupURL := EncodeBackupURL("backup-1", "pvc-1", mockDriverURL)
	backupInfo, err := InspectBackup(backupURL)
	assert.Error(err)
	assert.Nil(backupInfo)

	// create pvc-1 config
	err = afero.WriteFile(m.fs, getVolumeFilePath("pvc-1"),
		[]byte(`{"Name":"pvc-1","Size":"2147483648","CreatedTime":"2021-05-12T00:52:01Z","LastBackupName":"backup-3","LastBackupAt":"2021-05-17T05:31:01Z"}`), 0644)
	assert.NoError(err)

	// create backups folder
	err = m.fs.MkdirAll(getBackupPath("pvc-1"), 0755)
	assert.NoError(err)

	// inspect an invalid backup-1 config
	err = afero.WriteFile(m.fs, getBackupConfigPath("backup-1", "pvc-1"), []byte(""), 0644)
	assert.NoError(err)
	backupInfo, err = InspectBackup(backupURL)
	assert.Error(err)
	assert.Nil(backupInfo)

	// create a in progress backup-1 config
	err = afero.WriteFile(m.fs, getBackupConfigPath("backup-1", "pvc-1"),
		[]byte(`{"Name":"backup-1"}`), 0644)
	assert.Error(err)
	backupInfo, err = InspectBackup(backupURL)
	assert.Error(err)
	assert.Nil(backupInfo)

	// create a valid backup-1 config
	err = afero.WriteFile(m.fs, getBackupConfigPath("backup-1", "pvc-1"),
		[]byte(`{"Name":"backup-1","VolumeName":"pvc-1","Size":"115343360","SnapshotName":"1eb35e75-73d8-4e8c-9761-3df6ec35ba9a","SnapshotCreatedAt":"2021-06-07T08:57:23Z","CreatedTime":"2021-06-07T08:57:25Z","Size":"115343360"}`), 0644)
	assert.NoError(err)

	// inspect backup-1 config
	backupInfo, err = InspectBackup(backupURL)
	assert.NoError(err)
	assert.Equal(backupInfo.Name, "backup-1")
	assert.Equal(backupInfo.URL, backupURL)
	assert.Equal(backupInfo.SnapshotName, "1eb35e75-73d8-4e8c-9761-3df6ec35ba9a")
	assert.Equal(backupInfo.SnapshotCreated, "2021-06-07T08:57:23Z")
	assert.Equal(backupInfo.Created, "2021-06-07T08:57:25Z")
	assert.Equal(backupInfo.Size, int64(115343360))
}

func BenchmarkBackupVolumeNames10ms32volumes(b *testing.B) {
	m := &mockStoreDriver{delay: 10 * time.Millisecond}
	m.Init()
	defer m.uninstall()

	// create 32 backup volumes
	for i := 1; i <= 32; i++ {
		pvc := fmt.Sprintf("pvc-%d", i)
		err := m.fs.MkdirAll(getVolumePath(pvc), 0755)
		assert.NoError(b, err)
		err = afero.WriteFile(m.fs, getVolumeFilePath(pvc), []byte(fmt.Sprintf(`{"Name":%s}`, pvc)), 0644)
		assert.NoError(b, err)
	}

	for i := 0; i < b.N; i++ {
		_, err := List("", mockDriverURL, true)
		assert.NoError(b, err)
	}
}

func BenchmarkBackupVolumeNames100ms32volumes(b *testing.B) {
	m := &mockStoreDriver{delay: 100 * time.Millisecond}
	m.Init()
	defer m.uninstall()

	// create 32 backup volumes
	for i := 1; i <= 32; i++ {
		pvc := fmt.Sprintf("pvc-%d", i)
		err := m.fs.MkdirAll(getVolumePath(pvc), 0755)
		assert.NoError(b, err)
		err = afero.WriteFile(m.fs, getVolumeFilePath(pvc), []byte(fmt.Sprintf(`{"Name":%s}`, pvc)), 0644)
		assert.NoError(b, err)
	}

	for i := 0; i < b.N; i++ {
		_, err := List("", mockDriverURL, true)
		assert.NoError(b, err)
	}
}

func BenchmarkBackupVolumeNames250ms32volumes(b *testing.B) {
	m := &mockStoreDriver{delay: 250 * time.Millisecond}
	m.Init()
	defer m.uninstall()

	// create 32 backup volumes
	for i := 1; i <= 32; i++ {
		pvc := fmt.Sprintf("pvc-%d", i)
		err := m.fs.MkdirAll(getVolumePath(pvc), 0755)
		assert.NoError(b, err)
		err = afero.WriteFile(m.fs, getVolumeFilePath(pvc), []byte(fmt.Sprintf(`{"Name":%s}`, pvc)), 0644)
		assert.NoError(b, err)
	}

	for i := 0; i < b.N; i++ {
		_, err := List("", mockDriverURL, true)
		assert.NoError(b, err)
	}
}

func BenchmarkBackupVolumeNames500ms32volumes(b *testing.B) {
	m := &mockStoreDriver{delay: 500 * time.Millisecond}
	m.Init()
	defer m.uninstall()

	// create 32 backup volumes
	for i := 1; i <= 32; i++ {
		pvc := fmt.Sprintf("pvc-%d", i)
		err := m.fs.MkdirAll(getVolumePath(pvc), 0755)
		assert.NoError(b, err)
		err = afero.WriteFile(m.fs, getVolumeFilePath(pvc), []byte(fmt.Sprintf(`{"Name":%s}`, pvc)), 0644)
		assert.NoError(b, err)
	}

	for i := 0; i < b.N; i++ {
		_, err := List("", mockDriverURL, true)
		assert.NoError(b, err)
	}
}

func BenchmarkListBackupVolumeBackups10ms(b *testing.B) {
	m := &mockStoreDriver{delay: 10 * time.Millisecond}
	m.Init()
	defer m.uninstall()

	// create pvc-1 config
	err := m.fs.MkdirAll(getBackupPath("pvc-1"), 0755)
	assert.NoError(b, err)
	err = afero.WriteFile(m.fs, getVolumeFilePath("pvc-1"), []byte(`{"Name":"pvc-1"}`), 0644)
	assert.NoError(b, err)

	// create 100 backups
	for i := 1; i <= 100; i++ {
		backup := fmt.Sprintf("backup-%d", i)
		err = afero.WriteFile(m.fs, getBackupConfigPath(backup, "pvc-1"),
			[]byte(fmt.Sprintf(`{"Name":"%s","CreatedTime":"%s"}`, backup, time.Now().String())), 0644)
		assert.NoError(b, err)
	}

	for i := 0; i < b.N; i++ {
		_, err = List("pvc-1", mockDriverURL, false)
		assert.NoError(b, err)
	}
}

func BenchmarkListBackupVolumeBackups100ms(b *testing.B) {
	m := &mockStoreDriver{delay: 100 * time.Millisecond}
	m.Init()
	defer m.uninstall()

	// create pvc-1 config
	err := m.fs.MkdirAll(getBackupPath("pvc-1"), 0755)
	assert.NoError(b, err)
	err = afero.WriteFile(m.fs, getVolumeFilePath("pvc-1"), []byte(`{"Name":"pvc-1"}`), 0644)
	assert.NoError(b, err)

	// create 100 backups
	for i := 1; i <= 100; i++ {
		backup := fmt.Sprintf("backup-%d", i)
		err = afero.WriteFile(m.fs, getBackupConfigPath(backup, "pvc-1"),
			[]byte(fmt.Sprintf(`{"Name":"%s","CreatedTime":"%s"}`, backup, time.Now().String())), 0644)
		assert.NoError(b, err)
	}

	for i := 0; i < b.N; i++ {
		_, err = List("pvc-1", mockDriverURL, false)
		assert.NoError(b, err)
	}
}

func BenchmarkListBackupVolumeBackups250ms(b *testing.B) {
	m := &mockStoreDriver{delay: 250 * time.Millisecond}
	m.Init()
	defer m.uninstall()

	// create pvc-1 config
	err := m.fs.MkdirAll(getBackupPath("pvc-1"), 0755)
	assert.NoError(b, err)
	err = afero.WriteFile(m.fs, getVolumeFilePath("pvc-1"), []byte(`{"Name":"pvc-1"}`), 0644)
	assert.NoError(b, err)

	// create 100 backups
	for i := 1; i <= 100; i++ {
		backup := fmt.Sprintf("backup-%d", i)
		err = afero.WriteFile(m.fs, getBackupConfigPath(backup, "pvc-1"),
			[]byte(fmt.Sprintf(`{"Name":"%s","CreatedTime":"%s"}`, backup, time.Now().String())), 0644)
		assert.NoError(b, err)
	}

	for i := 0; i < b.N; i++ {
		_, err = List("pvc-1", mockDriverURL, false)
		assert.NoError(b, err)
	}
}

func BenchmarkListBackupVolumeBackups500ms(b *testing.B) {
	m := &mockStoreDriver{delay: 500 * time.Millisecond}
	m.Init()
	defer m.uninstall()

	// create pvc-1 config
	err := m.fs.MkdirAll(getBackupPath("pvc-1"), 0755)
	assert.NoError(b, err)
	err = afero.WriteFile(m.fs, getVolumeFilePath("pvc-1"), []byte(`{"Name":"pvc-1"}`), 0644)
	assert.NoError(b, err)

	// create 100 backups
	for i := 1; i <= 100; i++ {
		backup := fmt.Sprintf("backup-%d", i)
		err = afero.WriteFile(m.fs, getBackupConfigPath(backup, "pvc-1"),
			[]byte(fmt.Sprintf(`{"Name":"%s","CreatedTime":"%s"}`, backup, time.Now().String())), 0644)
		assert.NoError(b, err)
	}

	for i := 0; i < b.N; i++ {
		_, err = List("pvc-1", mockDriverURL, false)
		assert.NoError(b, err)
	}
}
