package a

import (
	"context"
	"errors"
	"fmt"
)

type DB struct{ dir string }

func (db *DB) Close()      {}
func (db *DB) Ping() error { return nil }
func (db *DB) Meta() *int  { return nil }

type Service struct {
	db    *DB
	extra *DB
}

func (s *Service) Close() {}

type testingT struct{}

func (testingT) Cleanup(func()) {}

var errBusy = errors.New("busy")

func OpenDB() (*DB, error)                  { return &DB{}, nil }
func OpenDBFor(t testingT) (*DB, error)     { return &DB{}, nil }
func openWithCleanup() (*DB, func(), error) { return &DB{}, func() {}, nil }
func openTwoDBs() (*DB, *DB, error)         { return &DB{}, &DB{}, nil }
func tryOpenDB() (*DB, bool, error)         { return nil, false, nil }
func wrapDB(db *DB) (*Service, error)       { return &Service{db: db}, nil }
func check() error                          { return nil }
func closeDB(db *DB) error                  { return nil }
func checkAndClose(db *DB) error            { return nil }
func isBusy(err error) bool                 { return errors.Is(err, errBusy) }

func LeaksOnNextError() (*Service, error) {
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
	if err := db.Ping(); err != nil {
		return nil, err // want `db \(line \d+\) stays open`
	}
	return &Service{db: db}, nil
}

func LeaksFirstOfTwo() (*Service, error) {
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
	extra, err := OpenDB()
	if err != nil {
		return nil, err // want `db \(line \d+\) stays open`
	}
	return &Service{db: db, extra: extra}, nil
}

func LeaksThroughHolder() (*Service, error) {
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
	s := &Service{db: db}
	if err := check(); err != nil {
		return nil, err // want `db \(line \d+\) stays open`
	}
	return s, nil
}

// NewNamed returns no closable type, its name makes it a constructor.
func NewNamed() (any, error) {
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
	if err := check(); err != nil {
		return nil, err // want `db \(line \d+\) stays open`
	}
	return db, nil
}

// useDB is no constructor.
func useDB() error {
	db, err := OpenDB()
	if err != nil {
		return err
	}
	if err := check(); err != nil {
		return err
	}
	db.Close()
	return nil
}

func ClosesInline() (*Service, error) {
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, err
	}
	return &Service{db: db}, nil
}

func ClosesInDefer() (_ *Service, err error) {
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			db.Close()
		}
	}()
	if err := db.Ping(); err != nil {
		return nil, err
	}
	return &Service{db: db}, nil
}

func ClosesInEarlierDefer() (_ *Service, err error) {
	s := &Service{}
	defer func() {
		if err != nil {
			s.Close()
		}
	}()
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
	s.db = db
	if err := db.Ping(); err != nil {
		return nil, err
	}
	return s, nil
}

func ClosesList(n int) (_ *Service, err error) {
	dbs := make([]*DB, n)
	defer func() {
		for _, db := range dbs {
			db.Close()
		}
	}()
	for i := range dbs {
		db, err := OpenDB()
		if err != nil {
			return nil, err
		}
		dbs[i] = db
	}
	if err := check(); err != nil {
		return nil, err
	}
	return &Service{}, nil
}

func ClosesWrapped(db *DB) (*Service, error) {
	s, err := wrapDB(db)
	if err != nil {
		return nil, err
	}
	if err := check(); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Service) open() (*DB, error) { return s.db, nil }

func (s *Service) OpenOwned() (*DB, error) {
	db, err := s.open()
	if err != nil {
		return nil, err
	}
	if err := check(); err != nil {
		s.Close()
		return nil, err
	}
	return db, nil
}

func ClosesWithCleanup() (*DB, error) {
	db, cleanup, err := openWithCleanup()
	if err != nil {
		return nil, err
	}
	if err := check(); err != nil {
		cleanup()
		return nil, err
	}
	return db, nil
}

func ErrorOfTheOpen(retry bool) (*DB, error) {
	for {
		db, err := OpenDB()
		if !isBusy(err) {
			return db, err
		}
		if !retry {
			return nil, err
		}
	}
}

func NilOrError() (*DB, error) {
	db, err := OpenDB()
	if err != nil || db == nil {
		if errors.Is(err, errBusy) {
			return nil, nil
		}
		return nil, err
	}
	return db, nil
}

func OpensWhenOK() (*DB, error) {
	db, ok, err := tryOpenDB()
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, errBusy
	}
	return db, nil
}

func ClosedByTest(t testingT) (*DB, error) {
	db, err := OpenDBFor(t)
	if err != nil {
		return nil, err
	}
	if err := check(); err != nil {
		return nil, err
	}
	return db, nil
}

func tryOpenState() (*DB, int, error) { return nil, 0, nil }

func OpensInOneState(n int) (*DB, error) {
	db, state, err := tryOpenState()
	if err != nil {
		return nil, err
	}
	switch state {
	case n:
		return db, nil
	default:
		return nil, errBusy
	}
}

func ClosesWrappedInDefer() (_ *Service, err error) {
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			db.Close()
		}
	}()
	s, err := wrapDB(db)
	if err != nil {
		return nil, err
	}
	if err := check(); err != nil {
		return nil, err
	}
	return s, nil
}

func ClosesOptionalField(open bool) (*Service, error) {
	s := &Service{}
	var err error
	if open {
		s.db, err = OpenDB()
		if err != nil {
			return nil, err
		}
	}
	if s.extra, err = OpenDB(); err != nil {
		if s.db != nil {
			s.db.Close()
		}
		return nil, err
	}
	return s, nil
}

func LeaksWhenDeferChecksShadowedErr() (*Service, error) {
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			db.Close()
		}
	}()
	if err := check(); err != nil {
		return nil, err // want `db \(line \d+\) stays open`
	}
	return &Service{db: db}, nil
}

func LeaksWhenDeferChecksOtherErr() (_ *Service, retErr error) {
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			db.Close()
		}
	}()
	if e := check(); e != nil {
		return nil, e // want `db \(line \d+\) stays open`
	}
	return &Service{db: db}, nil
}

func LeaksWhenDeferMissesNewError() (*Service, error) {
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			db.Close()
		}
	}()
	if db.dir == "" {
		return nil, errBusy // want `db \(line \d+\) stays open`
	}
	return &Service{db: db}, nil
}

func ClosesWhenDeferChecksReturnedErr() (*Service, error) {
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			db.Close()
		}
	}()
	if err = check(); err != nil {
		return nil, fmt.Errorf("check: %w", err)
	}
	return &Service{db: db}, nil
}

func LeaksWhenDeferOnlyReads() (*Service, error) {
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
	defer fmt.Println(db.dir)
	if err := check(); err != nil {
		return nil, err // want `db \(line \d+\) stays open`
	}
	return &Service{db: db}, nil
}

func LeaksWithNamedErr() (_ *Service, err error) {
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
	if err = db.Ping(); err != nil {
		return nil, err // want `db \(line \d+\) stays open`
	}
	return &Service{db: db}, nil
}

func LeaksNamedResource() (db *DB, err error) {
	db, err = OpenDB()
	if err != nil {
		return nil, err
	}
	if e := check(); e != nil {
		return nil, e // want `db \(line \d+\) stays open`
	}
	return db, nil
}

func LeaksOnNilMethodResult() (*Service, error) {
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
	if db.Meta() == nil {
		return nil, errBusy // want `db \(line \d+\) stays open`
	}
	return &Service{db: db}, nil
}

func LeaksWhenErrorReadsIt() (*Service, error) {
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
	if db.dir == "" {
		return nil, fmt.Errorf("bad %s", db.dir) // want `db \(line \d+\) stays open`
	}
	return &Service{db: db}, nil
}

func ClosesInReturn() (*Service, error) {
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
	if err := check(); err != nil {
		return nil, errors.Join(err, closeDB(db))
	}
	return &Service{db: db}, nil
}

func LeaksFromVarDecl() (*Service, error) {
	var db, err = OpenDB()
	if err != nil {
		return nil, err
	}
	if err := check(); err != nil {
		return nil, err // want `db \(line \d+\) stays open`
	}
	return &Service{db: db}, nil
}

func LeaksSecondResult() (*Service, error) {
	db, extra, err := openTwoDBs()
	if err != nil {
		return nil, err
	}
	if err := check(); err != nil {
		db.Close()
		return nil, err // want `extra \(line \d+\) stays open`
	}
	return &Service{db: db, extra: extra}, nil
}

func ClosesThroughMethodValue() (*Service, error) {
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
	undo := db.Close
	if err := check(); err != nil {
		undo()
		return nil, err
	}
	return &Service{db: db}, nil
}

func ClosesWithContext(ctx context.Context) (*Service, error) {
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
	context.AfterFunc(ctx, db.Close)
	if err := check(); err != nil {
		return nil, err
	}
	return &Service{db: db}, nil
}

func LeaksFromLoop(n int) (*Service, error) {
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
outer:
	for i := range n {
		for {
			switch i {
			case 3:
				break outer
			case 4:
				goto bad
			}
			continue outer
		}
	}
	return &Service{db: db}, nil
bad:
	return nil, errBusy // want `db \(line \d+\) stays open`
}

func LeaksInTypeSwitch(x any) (*Service, error) {
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
	switch x.(type) {
	case int:
	default:
		return nil, errBusy // want `db \(line \d+\) stays open`
	}
	return &Service{db: db}, nil
}

func ClosesInCallee() (*Service, error) {
	db, extra, err := openTwoDBs()
	if err != nil {
		return nil, err
	}
	if err := checkAndClose(db); err != nil {
		extra.Close()
		return nil, err
	}
	return &Service{extra: extra}, nil
}

type result struct{ db *DB }

func ClosesFieldOfNamedResult() (res result, err error) {
	defer func() {
		if err != nil && res.db != nil {
			res.db.Close()
		}
	}()
	db, err := OpenDB()
	if err != nil {
		return res, err
	}
	res.db = db
	if err := check(); err != nil {
		return res, err
	}
	return res, nil
}

func LeaksSiblingField() (*Service, error) {
	s := &Service{}
	var err error
	if s.db, err = OpenDB(); err != nil {
		return nil, err
	}
	if s.extra, err = OpenDB(); err != nil {
		s.db.Close()
		return nil, err
	}
	if err := check(); err != nil {
		s.db.Close()
		return nil, err // want `s.extra \(line \d+\) stays open`
	}
	return s, nil
}

func LeaksWhenCompoundDeferChecksShadowedErr(keep bool) (*Service, error) {
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil && !keep {
			db.Close()
		}
	}()
	if err := check(); err != nil {
		return nil, err // want `db \(line \d+\) stays open`
	}
	return &Service{db: db}, nil
}

func LeaksAfterBlankAssign() (*Service, error) {
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
	_ = db
	if err := check(); err != nil {
		return nil, err // want `db \(line \d+\) stays open`
	}
	return &Service{db: db}, nil
}

func ClosesThroughPlainStruct() (*Service, error) {
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
	res := &result{db: db}
	if err := check(); err != nil {
		res.db.Close()
		return nil, err
	}
	return &Service{db: db}, nil
}

func ClosesThroughPlainStructField() (*Service, error) {
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
	var res result
	res.db = db
	if err := check(); err != nil {
		res.db.Close()
		return nil, err
	}
	return &Service{db: db}, nil
}

func ClosesThroughVarHolder() (*Service, error) {
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
	var s = &Service{db: db}
	if err := check(); err != nil {
		s.Close()
		return nil, err
	}
	return &Service{db: db}, nil
}

func ClosesAfterReversedNilCheck() (*Service, error) {
	db, err := OpenDB()
	if nil != err {
		return nil, err
	}
	if err := check(); err != nil {
		db.Close()
		return nil, err
	}
	return &Service{db: db}, nil
}

func LeaksPastReversedGuard() (*Service, error) {
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
	defer func() {
		if nil != err {
			db.Close()
		}
	}()
	if other := check(); other != nil {
		return nil, other // want `db \(line \d+\) stays open when this error returns: close it first`
	}
	return &Service{db: db}, nil
}

func ClosesAfterNilCheckInParens() (*Service, error) {
	db, err := OpenDB()
	if (err) != nil {
		return nil, err
	}
	if err := check(); err != nil {
		db.Close()
		return nil, err
	}
	return &Service{db: db}, nil
}

func ClosesInTwoGuards() (*Service, error) {
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			db.Close()
		}
	}()
	var otherErr error
	defer func() {
		if otherErr != nil {
			db.Close()
		}
	}()
	if err = check(); err != nil {
		return nil, err
	}
	if otherErr = check(); otherErr != nil {
		return nil, otherErr
	}
	return &Service{db: db}, nil
}

func ClosesInTwoEarlierGuards() (*Service, error) {
	var db *DB
	var err, otherErr error
	defer func() {
		if err != nil {
			db.Close()
		}
	}()
	defer func() {
		if otherErr != nil {
			db.Close()
		}
	}()
	db, err = OpenDB()
	if err != nil {
		return nil, err
	}
	if err = check(); err != nil {
		return nil, err
	}
	if otherErr = check(); otherErr != nil {
		return nil, otherErr
	}
	return &Service{db: db}, nil
}

func ClosesTheArgumentOfADeferredFunc() (*DB, error) {
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
	defer func(d *DB) { d.Close() }(db)
	return nil, check()
}

func LeaksTheArgumentOfADeferredFunc() (*DB, error) {
	db, err := OpenDB()
	if err != nil {
		return nil, err
	}
	defer func(d *DB) { _ = d.Ping() }(db)
	return nil, check() // want `db \(line \d+\) stays open when this error returns: close it first`
}
