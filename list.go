package backupstore

import (
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"

	"github.com/gammazero/workerpool"

	"github.com/longhorn/backupstore/types"
	"github.com/longhorn/backupstore/util"
)

type VolumeInfo struct {
	Name           string
	Size           int64 `json:",string"`
	Labels         map[string]string
	Created        string
	LastBackupName string
	LastBackupAt   string
	DataStored     int64 `json:",string"`

	Messages map[types.MessageType]string

	Backups map[string]*BackupInfo `json:",omitempty"`

	BackingImageName     string
	BackingImageChecksum string
	StorageClassname     string
	DataEngine           string

	LinkedCloneSourceVolume   string `json:",omitempty"`
	LinkedCloneSourceSnapshot string `json:",omitempty"`

	BackupEncryptionSecret string `json:",omitempty"`
}

type BackupInfo struct {
	Name                  string
	URL                   string
	SnapshotName          string
	SnapshotCreated       string
	Created               string
	Size                  int64 `json:",string"`
	Labels                map[string]string
	Parameters            map[string]string
	IsIncremental         bool
	CompressionMethod     string `json:",omitempty"`
	NewlyUploadedDataSize int64  `json:",string"`
	ReUploadedDataSize    int64  `json:",string"`

	VolumeName             string `json:",omitempty"`
	VolumeSize             int64  `json:",string,omitempty"`
	VolumeCreated          string `json:",omitempty"`
	VolumeBackingImageName string `json:",omitempty"`

	BackupEncryptionSecret string `json:",omitempty"`

	Messages map[types.MessageType]string
}

// isDeletedVolumeLeftover checks if a volume folder is what remains of a deleted
// volume, meaning it has neither volume.cfg nor any backup. It returns false if
// the backupstore cannot be listed, so that the failure is still reported.
func isDeletedVolumeLeftover(driver BackupStoreDriver, volumeName string) bool {
	files, err := driver.List(getVolumePath(volumeName))
	if err != nil || slices.Contains(files, VOLUME_CONFIG_FILE) {
		return false
	}

	backupFiles, err := driver.List(getBackupPath(volumeName))
	if err != nil {
		return false
	}
	return len(util.ExtractNames(backupFiles, BACKUP_CONFIG_PREFIX, CFG_SUFFIX)) == 0
}

// addListVolume returns a nil VolumeInfo if skipDeleted is true and the volume
// turns out to be a leftover of a deleted volume.
func addListVolume(driver BackupStoreDriver, volumeName string, volumeOnly, skipDeleted bool) (*VolumeInfo, error) {
	if volumeName == "" {
		return nil, fmt.Errorf("invalid empty volume Name")
	}

	if !util.ValidateName(volumeName) {
		return nil, fmt.Errorf("invalid volume name %v", volumeName)
	}

	volumeInfo := &VolumeInfo{Messages: make(map[types.MessageType]string)}
	if !volumeExists(driver, volumeName) {
		// The volume can be deleted after its name has been listed
		if skipDeleted && isDeletedVolumeLeftover(driver, volumeName) {
			return nil, nil
		}

		// If the backup volume folder exist but volume.cfg not exist
		// save the error in Messages field
		volumeInfo.Messages[types.MessageTypeError] = fmt.Sprintf("cannot find %v in backupstore", getVolumeFilePath(volumeName))
		return volumeInfo, nil
	}

	if volumeOnly {
		return volumeInfo, nil
	}

	// try to find all backups for this volume
	backupNames, err := getBackupNamesForVolume(driver, volumeName)
	if err != nil {
		volumeInfo.Messages[types.MessageTypeError] = err.Error()
		return volumeInfo, nil
	}
	volumeInfo.Backups = make(map[string]*BackupInfo)
	for _, backupName := range backupNames {
		volumeInfo.Backups[backupName] = &BackupInfo{}
	}
	return volumeInfo, nil
}

func List(volumeName, destURL string, volumeOnly bool) (map[string]*VolumeInfo, error) {
	driver, err := GetBackupStoreDriver(destURL)
	if err != nil {
		return nil, err
	}

	jobQueues := workerpool.New(runtime.NumCPU() * 16)
	defer jobQueues.StopWait()

	var resp = make(map[string]*VolumeInfo)
	volumeNames := []string{volumeName}
	if volumeName == "" {
		volumeNames, err = getVolumeNames(jobQueues, driver)
		if err != nil {
			return nil, err
		}
	}

	// A volume requested by name is always returned
	skipDeleted := volumeName == ""

	var errs []string
	for _, volumeName := range volumeNames {
		volumeInfo, err := addListVolume(driver, volumeName, volumeOnly, skipDeleted)
		if err != nil {
			errs = append(errs, err.Error())
			continue
		}
		if volumeInfo == nil {
			continue
		}
		resp[volumeName] = volumeInfo
	}

	if len(errs) > 0 {
		return nil, errors.New(strings.Join(errs, "\n"))
	}
	return resp, nil
}
