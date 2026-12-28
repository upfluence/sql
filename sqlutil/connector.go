package sqlutil

import (
	"context"
	stdsql "database/sql"
	"database/sql/driver"

	"github.com/upfluence/errors"
)

// ConnectorMiddleware wraps the driver connector of a database, given the
// name of its driver, e.g. to instrument the connections.
type ConnectorMiddleware interface {
	WrapConnector(string, driver.Connector) driver.Connector
}

// WithConnectorMiddleware wraps the driver connector of this database.
func WithConnectorMiddleware(m ConnectorMiddleware) DBOption {
	return func(i *dbInput) {
		i.connectorMiddlewares = append(i.connectorMiddlewares, m)
	}
}

func (i *dbInput) openStdDB() (*stdsql.DB, error) {
	if len(i.connectorMiddlewares) == 0 {
		return stdsql.Open(i.driver, i.uri) //nolint:wrapcheck
	}

	c, err := openConnector(i.driver, i.uri)

	if err != nil {
		return nil, err
	}

	for _, m := range i.connectorMiddlewares {
		c = m.WrapConnector(i.driver, c)
	}

	return stdsql.OpenDB(c), nil
}

// openConnector returns the connector stdsql.Open would use. database/sql
// only exposes the registered drivers through the databases it opens, so a
// driver.DriverContext builds a first connector, closed right away, before
// the one returned.
func openConnector(driverName, dsn string) (driver.Connector, error) {
	db, err := stdsql.Open(driverName, dsn)

	if err != nil {
		return nil, errors.Wrap(err, "cannot open the database")
	}

	d := db.Driver()

	if err := db.Close(); err != nil {
		return nil, errors.Wrap(err, "cannot close the database")
	}

	dc, ok := d.(driver.DriverContext)

	if !ok {
		return dsnConnector{driver: d, dsn: dsn}, nil
	}

	c, err := dc.OpenConnector(dsn)

	if err != nil {
		return nil, errors.Wrap(err, "cannot open the connector")
	}

	return c, nil
}

type dsnConnector struct {
	driver driver.Driver
	dsn    string
}

func (c dsnConnector) Connect(context.Context) (driver.Conn, error) {
	return c.driver.Open(c.dsn) //nolint:wrapcheck
}

func (c dsnConnector) Driver() driver.Driver { return c.driver }
