package lake

import "context"

type directDeletions map[int64]struct {
	file      directFile
	positions []int64
}

func (d directDeletions) add(row directReadRow) {
	group := d[row.File.id]
	group.file = row.File
	group.positions = append(group.positions, row.Position)
	d[row.File.id] = group
}

func (d directDeletions) stage(ctx context.Context, catalog *directCatalog) ([]directDelete, error) {
	files := make([]directDelete, 0, len(d))
	for _, group := range d {
		file, err := catalog.stageDeletes(ctx, group.file, group.positions)
		if err != nil {
			return nil, err
		}
		files = append(files, file)
	}
	return files, nil
}
