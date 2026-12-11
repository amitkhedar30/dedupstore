package wal

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// OSFile is a File on disk. Sync runs fsync on a separate goroutine and then calls
// done through post, so that the caller's event loop is not blocked by the disk.
type OSFile struct {
	f    *os.File
	post func(func())
	reqs chan func()
	quit chan struct{}
	once sync.Once
	cerr error
}

var _ File = (*OSFile)(nil)

// OpenOSFile opens (creating it if need be) the log file at path. post runs a
// function on the caller's event loop; if nil, done is called on the syncing
// goroutine.
func OpenOSFile(path string, post func(func())) (*OSFile, error) {
	created := false
	if _, err := os.Stat(path); os.IsNotExist(err) {
		created = true
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	if created {
		// A new file is not durable until its directory entry is.
		if d, err := os.Open(filepath.Dir(path)); err == nil {
			d.Sync()
			d.Close()
		}
	}
	o := &OSFile{f: f, post: post, reqs: make(chan func(), 16), quit: make(chan struct{})}
	go o.run()
	return o, nil
}

func (o *OSFile) run() {
	defer close(o.quit)
	for done := range o.reqs {
		if err := o.f.Sync(); err != nil {
			// After a failed fsync the kernel may have dropped the data and the next
			// fsync may report success. The only safe thing is to stop.
			panic(fmt.Sprintf("wal: fsync failed: %v", err))
		}
		if o.post != nil {
			o.post(done)
		} else {
			done()
		}
	}
}

// ReadAll implements File.
func (o *OSFile) ReadAll() ([]byte, error) {
	if _, err := o.f.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	return io.ReadAll(o.f)
}

// Append implements File.
func (o *OSFile) Append(p []byte) error {
	_, err := o.f.Write(p)
	return err
}

// Sync implements File.
func (o *OSFile) Sync(done func()) { o.reqs <- done }

// TruncateTo implements File.
func (o *OSFile) TruncateTo(size int64) error {
	if err := o.f.Truncate(size); err != nil {
		return err
	}
	return o.f.Sync()
}

// Close implements File. It waits for syncs already asked for.
func (o *OSFile) Close() error {
	o.once.Do(func() {
		close(o.reqs)
		<-o.quit
		o.cerr = o.f.Close()
	})
	return o.cerr
}
