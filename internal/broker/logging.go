package broker

import (
	"fmt"
	"log/slog"
	"os"
	"strings"
)

func Logger(filePath string) (*slog.Logger, error) {

	if filePath == "" {
		filePath = "broker.log"
	}

	file, err := os.OpenFile(filePath, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0644)

	if err != nil {
		return nil, fmt.Errorf("failed to open or create log file, %w", err)
	}

	opts := &slog.HandlerOptions{
		AddSource: true,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if a.Key == slog.SourceKey {
				src := a.Value.Any().(*slog.Source)
				pathArr := strings.Split(src.File, "/")
				l := len(pathArr)
				a.Value = slog.StringValue(strings.Join(pathArr[l-2:l], "/") + ":" + fmt.Sprint(src.Line))
			}

			return a
		},
	}

	handler := slog.NewJSONHandler(file, opts)

	logger := slog.New(handler)

	return logger, nil
}
