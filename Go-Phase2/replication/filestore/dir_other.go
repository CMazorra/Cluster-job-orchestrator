//go:build !unix

package filestore

import (
	"errors"
	"os"
)

// Directories cannot be synced here, so no save could be promised to last.
func lockDir(string) (*os.File, error) { return nil, errors.ErrUnsupported }

func syncDir(string) error { return errors.ErrUnsupported }
