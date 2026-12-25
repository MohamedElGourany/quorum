//go:build !unix

package storage

import (
	"io"
	"os"
)

const lockName = "lock"

// lockFile does not lock on systems without flock. Starting two servers on the
// same folder is not detected there.
func lockFile(path string) (io.Closer, error) {
	return os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
}
