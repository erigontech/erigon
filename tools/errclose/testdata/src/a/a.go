package a

import "errors"

type DB struct{ dir string }

func (db *DB) Close()      {}
func (db *DB) Ping() error { return nil }
func (db *DB) Get() []byte { return nil }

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
func ViewOnBytes(b []byte) (*DB, error)     { return &DB{}, nil }
func openWithCleanup() (*DB, func(), error) { return &DB{}, func() {}, nil }
func tryOpenDB() (*DB, bool, error)         { return nil, false, nil }
func wrapDB(db *DB) (*Service, error)       { return &Service{db: db}, nil }
func check() error                          { return nil }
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

func Borrowed(b []byte) (*DB, error) {
	db, err := ViewOnBytes(b)
	if err != nil {
		return nil, err
	}
	if err := check(); err != nil {
		return nil, err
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
