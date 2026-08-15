package wuid

import (
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"github.com/edwingeng/wuid/mysql/wuid"
)

var (
	mu          sync.Mutex
	w           *wuid.WUID
	initialized bool
	initErr     error
	initDSN     string
)

// Init initializes the MySQL-backed WUID generator exactly once. Loading
// errors are returned so callers can fail closed instead of generating
// duplicate/zero ids after a failed load.
func Init(dsn string) error {
	mu.Lock()
	defer mu.Unlock()

	if initialized {
		if initErr != nil {
			return initErr
		}
		if dsn != "" && dsn != initDSN {
			return errors.New("wuid already initialized with another dsn")
		}
		return nil
	}

	newDB := func() (*sql.DB, bool, error) {
		db, err := sql.Open("mysql", dsn)
		if err != nil {
			return nil, false, err
		}
		return db, true, nil
	}

	generator := wuid.NewWUID("default", nil)
	if err := generator.LoadH28FromMysql(newDB, "wuid"); err != nil {
		initErr = err
		initialized = true
		return initErr
	}

	w = generator
	initDSN = dsn
	initialized = true
	return nil
}

// GenUid returns a unique id and any initialization/load error. It never
// returns an id when initialization failed.
func GenUid(dsn string) (string, error) {
	if err := Init(dsn); err != nil {
		return "", err
	}
	if w == nil {
		return "", errors.New("wuid generator is not initialized")
	}
	return fmt.Sprintf("%#016x", w.Next()), nil
}

func CombineId(aid, bid string) string {
	a, errA := strconv.ParseUint(aid, 0, 64)
	b, errB := strconv.ParseUint(bid, 0, 64)
	if errA == nil && errB == nil {
		if a > b {
			return fmt.Sprintf("%s_%s", bid, aid)
		}
		return fmt.Sprintf("%s_%s", aid, bid)
	}
	if aid > bid {
		return fmt.Sprintf("%s_%s", bid, aid)
	}
	return fmt.Sprintf("%s_%s", aid, bid)
}

func SplitId(cid string) (string, string, error) {
	parts := strings.Split(cid, "_")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", errors.New("invalid conversation id format")
	}
	return parts[0], parts[1], nil
}
