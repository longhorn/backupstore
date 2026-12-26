package util

import (
	"os"
	"path/filepath"
	"testing"
)

func TestGetMountPoint(t *testing.T) {
	testCases := []struct {
		name      string
		host      string
		sharePath string
		expected  string
		expectErr bool
	}{
		{
			name:      "nfs share",
			host:      "nfs-server.example.com:",
			sharePath: "/opt/backupstore",
			expected:  filepath.Join(MountDir, "nfs-server_example_com", "opt", "backupstore"),
		},
		{
			name:      "cifs share",
			host:      "cifs-server.example.com",
			sharePath: "/backupstore",
			expected:  filepath.Join(MountDir, "cifs-server_example_com", "backupstore"),
		},
		{
			name:      "root of the export",
			host:      "nfs-server.example.com:",
			sharePath: "/",
			expected:  filepath.Join(MountDir, "nfs-server_example_com"),
		},
		{
			name:      "parent reference inside the share path",
			host:      "nfs-server.example.com:",
			sharePath: "/opt/../backupstore",
			expected:  filepath.Join(MountDir, "nfs-server_example_com", "backupstore"),
		},
		{
			name:      "parent reference to another server directory",
			host:      "nfs-server.example.com:",
			sharePath: "/../other-server/backupstore",
			expectErr: true,
		},
		{
			name:      "parent reference out of the mount directory",
			host:      "nfs-server.example.com:",
			sharePath: "/../../../../usr/local/bin",
			expectErr: true,
		},
		{
			name:      "parent reference to a sibling with the same prefix",
			host:      "nfs-server.example.com:",
			sharePath: "/../nfs-server_example_com2/backupstore",
			expectErr: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			mountPoint, err := GetMountPoint(tc.host, tc.sharePath)
			if tc.expectErr {
				if err == nil {
					t.Fatalf("GetMountPoint(%q, %q) = %q, expected an error", tc.host, tc.sharePath, mountPoint)
				}
				return
			}
			if err != nil {
				t.Fatalf("GetMountPoint(%q, %q): %v", tc.host, tc.sharePath, err)
			}
			if mountPoint != tc.expected {
				t.Fatalf("GetMountPoint(%q, %q) = %q, expected %q", tc.host, tc.sharePath, mountPoint, tc.expected)
			}
		})
	}
}

func TestCheckMountPointLinks(t *testing.T) {
	mountDir := t.TempDir()
	outside := t.TempDir()
	share := filepath.Join(mountDir, "nfs-server_example_com", "export")
	if err := os.MkdirAll(filepath.Join(share, "dir"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(share, "link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(share, "dir"), filepath.Join(share, "inner-link")); err != nil {
		t.Fatal(err)
	}

	testCases := []struct {
		name       string
		mountPoint string
		expectErr  bool
	}{
		{name: "existing directory", mountPoint: filepath.Join(share, "dir")},
		{name: "new directory below an existing one", mountPoint: filepath.Join(share, "dir", "new")},
		{name: "new server directory", mountPoint: filepath.Join(mountDir, "other-server", "export")},
		{name: "mount directory itself", mountPoint: mountDir},
		{name: "symbolic link as ancestor", mountPoint: filepath.Join(share, "link", "newdir"), expectErr: true},
		{name: "symbolic link as mount point", mountPoint: filepath.Join(share, "link"), expectErr: true},
		{name: "symbolic link that stays inside", mountPoint: filepath.Join(share, "inner-link", "new"), expectErr: true},
		{name: "outside of the mount directory", mountPoint: outside, expectErr: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := checkMountPointLinks(mountDir, tc.mountPoint)
			if tc.expectErr && err == nil {
				t.Fatalf("checkMountPointLinks(%q) returned no error", tc.mountPoint)
			}
			if !tc.expectErr && err != nil {
				t.Fatalf("checkMountPointLinks(%q): %v", tc.mountPoint, err)
			}
		})
	}
}

func TestCreateMountPoint(t *testing.T) {
	mountDir := filepath.Join(t.TempDir(), "mounts")
	outside := t.TempDir()
	share := filepath.Join(mountDir, "nfs-server_example_com", "export")

	if err := createMountPoint(mountDir, share); err != nil {
		t.Fatalf("createMountPoint(%q): %v", share, err)
	}
	if info, err := os.Stat(share); err != nil || !info.IsDir() {
		t.Fatalf("mount point %q was not created: %v", share, err)
	}

	// The share is mounted now and its content comes from the server.
	if err := os.Symlink(outside, filepath.Join(share, "link")); err != nil {
		t.Fatal(err)
	}
	if err := createMountPoint(mountDir, filepath.Join(share, "link", "newdir")); err == nil {
		t.Fatal("createMountPoint through a symbolic link returned no error")
	}
	if _, err := os.Lstat(filepath.Join(outside, "newdir")); !os.IsNotExist(err) {
		t.Fatalf("directory was created outside of the mount directory: %v", err)
	}

	if err := createMountPoint(mountDir, outside); err == nil {
		t.Fatal("createMountPoint outside of the mount directory returned no error")
	}
}
