#!/bin/sh
# Points each adapter at the core's current pushed commit. Run after a commit that changes the core.
set -e
commit=$(git rev-parse origin/main)
for module in sqlite postgres; do
	(cd "$module" && GOWORK=off GOPRIVATE=github.com/Lakeshore-Labs go get "github.com/Lakeshore-Labs/acp-memory@$commit" && GOWORK=off GOPRIVATE=github.com/Lakeshore-Labs go mod tidy && GOWORK=off go build ./...)
done
