# Build and test the service image

The image runs under an unprivileged user and uses locked Python dependencies. The build installs from a local wheel bundle. It includes the application source, contracts, and synthetic fixtures.

## Linux amd64 wheel bundle

Use Python 3.12-compatible Linux wheels and a trusted package connection.

```sh
uv export --frozen --no-dev --group service --no-emit-project --format requirements-txt --output-file artifacts/service-wheels/requirements.txt
python -m pip download --require-hashes --only-binary=:all: --platform manylinux_2_28_x86_64 --platform manylinux_2_17_x86_64 --platform manylinux2014_x86_64 --python-version 3.12 --implementation cp --abi cp312 --dest artifacts/service-wheels -r artifacts/service-wheels/requirements.txt
docker build --network=none --pull=false --platform linux/amd64 --build-context nexus_wheels=artifacts/service-wheels -f infra/flagship/Dockerfile -t nexus-service:local .
```

The pinned base image must be available locally for an offline build.

## Verify the image

Use `scripts/service_image_smoke.py` in the container with the root filesystem read-only, networking disabled, and a new writable directory mounted at `/evidence`. The script validates source data, runs dbt, builds a forecast and replenishment plan, and records the results. The [security guide](../../docs/portfolio/SECURITY.md) describes requirements for remote deployment.
