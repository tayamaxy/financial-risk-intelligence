# Decision log

Record the context, decision, and consequences of architectural and
methodological choices here.

## 001 — Repository foundation

- Context — Local development uses Python 3.12.6 and Databricks Free Edition
  uses Python 3.12.3. Both need to use the same project source.
- Decision — Use a standard `src/` layout, setuptools packaging, and Python
  3.12 compatibility across patch releases. Put pytest and Ruff in the
  optional `dev` extra. Synchronize source through GitHub and Databricks
  Git folders.
- Consequences — An editable install makes the package importable during
  local development. The initial package has zero runtime dependencies.
