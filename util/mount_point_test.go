package util

import (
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
