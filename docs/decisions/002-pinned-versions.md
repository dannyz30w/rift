# ADR 002: Pinned Toolchain, Container, and Dependency Versions

- **Status:** Accepted
- **Context:** Hard Rule #6 requires pinning every Docker image and Go module to an exact version to prevent unannounced API drift and ensure reproducible experiment reruns.
- **Decision:** Pin exact versions verified on 2026-12-08:
  - Go: `1.27.5` (`go.mod` + CI `actions/setup-go`)
  - Go modules: `github.com/anishathalye/porcupine v1.3.1`, `gopkg.in/yaml.v3 v3.0.1`
  - Qdrant: `qdrant/qdrant:v1.20.3` (latest `v1.20.x` patch)
  - Weaviate: `cr.weaviate.io/semitechnologies/weaviate:1.41.2` (latest `v1.41.x` patch)
  - Network fault sidecar base: `alpine:3.23.8`
  - Pumba: `ghcr.io/alexei-led/pumba:1.6.0`
  - Clock skew: `github.com/bkaznowski/epochd/cmd/faketimectl@v0.9.0`
  - Python packages: exact `==` pins in `analysis/requirements.txt`
- **Consequences:** No `:latest` container tags anywhere in `deploy/` or `.github/workflows/` (only `ubuntu-latest` for the GitHub Actions runner image per blueprint Section 5/15).
