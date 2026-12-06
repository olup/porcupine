package main

import (
	"errors"
	"strconv"
	"time"

	lakeapi "github.com/olup/porcupine/internal/lake"
)

func (s settings) nativeBackupConfiguration() (*lakeapi.NativeBackupConfig, error) {
	directory := s.get("PORCUPINE_BACKUP_DIR")
	remote, err := s.lakeS3Configuration("PORCUPINE_BACKUP_S3_", "backup")
	if err != nil {
		return nil, err
	}
	if directory != "" && remote != nil {
		return nil, errors.New("configure PORCUPINE_BACKUP_DIR or PORCUPINE_BACKUP_S3_BUCKET, not both")
	}
	if directory == "" && remote == nil {
		for _, name := range []string{"PORCUPINE_BACKUP_INTERVAL", "PORCUPINE_BACKUP_TIMEOUT", "PORCUPINE_BACKUP_RETAIN"} {
			if s.get(name) != "" {
				return nil, errors.New("configure PORCUPINE_BACKUP_DIR or PORCUPINE_BACKUP_S3_BUCKET to enable native backups")
			}
		}
		return nil, nil
	}
	config := &lakeapi.NativeBackupConfig{Directory: directory, S3: remote}
	for _, field := range []struct {
		name     string
		target   *time.Duration
		min, max time.Duration
	}{
		{"PORCUPINE_BACKUP_INTERVAL", &config.Interval, time.Minute, 365 * 24 * time.Hour},
		{"PORCUPINE_BACKUP_TIMEOUT", &config.Timeout, time.Second, time.Hour},
	} {
		if raw := s.get(field.name); raw != "" {
			duration, err := time.ParseDuration(raw)
			if err != nil || duration < field.min || duration > field.max {
				return nil, errors.New("invalid " + field.name)
			}
			*field.target = duration
		}
	}
	if raw := s.get("PORCUPINE_BACKUP_RETAIN"); raw != "" {
		retain, err := strconv.Atoi(raw)
		if err != nil || retain < 1 || retain > 1000 {
			return nil, errors.New("PORCUPINE_BACKUP_RETAIN must be between 1 and 1000")
		}
		config.Retain = retain
	}
	return config, nil
}
