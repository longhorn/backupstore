package util

import (
	"testing"

	"github.com/longhorn/backupstore/types"
)

func TestGetBackupCredentialForwardsEncryptionEnv(t *testing.T) {
	t.Setenv(types.BackupEncryptionSecret, "longhorn-backup-encryption")
	t.Setenv(types.BackupEncryptionKey, "dGVzdC1rZXktMzItYnl0ZXMtZXhhbXBsZQ==")
	// Clear storage-provider vars so S3 collection stays empty aside from optional blanks.
	for _, key := range []string{
		types.AWSAccessKey, types.AWSSecretKey, types.AWSEndPoint, types.AWSCert,
		types.HTTPSProxy, types.HTTPProxy, types.NOProxy, types.VirtualHostedStyle,
		types.AWSSignAcceptEncoding,
	} {
		t.Setenv(key, "")
	}

	for _, backupURL := range []string{
		"s3://bucket@us-east-1/",
		"nfs://nfs-server.example.com:/backups",
		"cifs://cifs-server.example.com/backups",
		"azblob://container@account/",
	} {
		t.Run(backupURL, func(t *testing.T) {
			credential, err := GetBackupCredential(backupURL)
			if err != nil {
				t.Fatalf("GetBackupCredential(%q): %v", backupURL, err)
			}
			if got := credential[types.BackupEncryptionSecret]; got != "longhorn-backup-encryption" {
				t.Fatalf("secret = %q, want longhorn-backup-encryption", got)
			}
			if got := credential[types.BackupEncryptionKey]; got != "dGVzdC1rZXktMzItYnl0ZXMtZXhhbXBsZQ==" {
				t.Fatalf("key = %q, want encryption key from env", got)
			}
		})
	}
}

func TestGetBackupCredentialOmitsUnsetEncryptionEnv(t *testing.T) {
	// Empty values must be treated as unset so NFS (and other) backups stay plaintext
	// when encryption env vars are not configured.
	t.Setenv(types.BackupEncryptionSecret, "")
	t.Setenv(types.BackupEncryptionKey, "")

	credential, err := GetBackupCredential("nfs://nfs-server.example.com:/backups")
	if err != nil {
		t.Fatalf("GetBackupCredential: %v", err)
	}
	if _, ok := credential[types.BackupEncryptionSecret]; ok {
		t.Fatal("unexpected encryption secret in credential map")
	}
	if _, ok := credential[types.BackupEncryptionKey]; ok {
		t.Fatal("unexpected encryption key in credential map")
	}
}

func TestGetBackupCredentialRejectsPartialEncryptionEnv(t *testing.T) {
	t.Setenv(types.BackupEncryptionSecret, "longhorn-backup-encryption")
	t.Setenv(types.BackupEncryptionKey, "")

	_, err := GetBackupCredential("nfs://nfs-server.example.com:/backups")
	if err == nil {
		t.Fatal("a Secret name without a key must fail")
	}
}
