# Development

## Setting Up Development Environment

### Prerequisites

- [uv](https://docs.astral.sh/uv/) for dependency management

### Installation

1. Clone the repository:

   ```bash
   git clone https://github.com/connectrpc/connect-py
   cd connect-py
   ```

2. Install dependencies:

   ```bash
   uv sync
   ```

## Development Workflow

We use `poe` as a task runner. Run `uv run poe` to list every task. Common ones:

```bash
# Run smoke checks: lint, unit tests, and connectrpc-fastapi and connectrpc-otel tests
uv run poe check

# Format code
uv run poe format

# Run unit tests
uv run poe test

# Run connectrpc-fastapi tests
uv run poe test-fastapi

# Run connectrpc-grpcreflect tests (not part of `check`)
uv run poe test-grpcreflect

# Run connectrpc-grpchealth tests (not part of `check`)
uv run poe test-grpchealth

# Run conformance tests (not part of `check`)
uv run poe test-conformance
```

## Code Style

We use:

- **ruff** for linting and formatting
- **ty** for type checking
- **pytest** for testing

The project follows strict type checking and formatting standards.

## Testing

### Unit Tests

```bash
uv run poe test
```

### Conformance Tests

The project uses the official Connect conformance test suite. The tests download the pinned conformance runner release on first use.

```bash
uv run poe test-conformance
```

## Code Generation

The project includes protobuf code generation for examples and tests:

```bash
uv run poe generate
```

## Releasing

To release a new version, follow the guide in [RELEASE.md](./RELEASE.md).

## Documentation

User guides live in the [connectrpc/connectrpc.com](https://github.com/connectrpc/connectrpc.com) repository.

The [API reference](https://connectrpc.github.io/connect-py/api/) is generated from docstrings, with pages in [`docs/`](./docs) and configuration in [`zensical.toml`](./zensical.toml):

```bash
# Build the API reference
uv run poe docs-build

# Serve it locally
uv run poe docs-serve
```

## Contributing

See [CONTRIBUTING.md](./CONTRIBUTING.md) for how to propose changes and submit a pull request.
