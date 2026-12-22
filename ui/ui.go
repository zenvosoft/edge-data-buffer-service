// Package ui embeds the pages and styles.
package ui

import "embed"

// Templates holds the page templates.
//
//go:embed templates/*.html
var Templates embed.FS

// Static holds files served under /assets/.
//
//go:embed static/*
var Static embed.FS
