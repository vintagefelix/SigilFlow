// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0

// Package k8sseed embeds the cold-start configuration set for the Kubernetes
// demo so a fresh install can bootstrap itself without copying files into the
// container image or publishing the configs by hand.
package k8sseed

import _ "embed"

// SeedJSON is the JSON map of config key -> business config used for
// first-boot seeding of the config center (routes, catalog and demo policies).
//
//go:embed configcenter-seed.json
var SeedJSON []byte
