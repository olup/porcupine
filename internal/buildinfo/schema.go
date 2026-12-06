package buildinfo

import "fmt"

type NewerSchemaError struct {
	Schema            string
	Stored, Supported int
}

func (e *NewerSchemaError) Error() string {
	return fmt.Sprintf("%s schema version %d is newer than Porcupine %s supports (%d); this database was upgraded by a newer Porcupine; restore the pre-upgrade recovery point or run the newer version", e.Schema, e.Stored, Version, e.Supported)
}

func SchemaTooNew(schema string, stored, supported int) error {
	return &NewerSchemaError{Schema: schema, Stored: stored, Supported: supported}
}
