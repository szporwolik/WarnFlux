package plugin

import (
	"time"

	"github.com/szporwolik/WarnFlux/internal/config"
)

// outputCfgForTest is the minimal output config a worker needs.
func outputCfgForTest() config.Output {
	return config.Output{ID: "paused-info", Type: "paused", Runtime: config.OutputRuntime{Timeout: time.Second}}
}
