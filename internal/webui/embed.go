//go:build darwin

package webui

import "embed"

//go:embed assets/*
var assetsFS embed.FS
