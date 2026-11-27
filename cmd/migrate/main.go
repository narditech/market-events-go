// Package main applies the embedded PostgreSQL migrations.
package main

import (
	"fmt"
	"os"

	"github.com/narditech/market-events-go/internal/config"
	"github.com/narditech/market-events-go/internal/dbschema"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(os.Stderr, "config: %v\n", err)
		os.Exit(1)
	}
	if err := dbschema.Up(cfg.DatabaseURL); err != nil {
		fmt.Fprintf(os.Stderr, "migrate: %v\n", err)
		os.Exit(1)
	}
	fmt.Println("migrations applied")
}
