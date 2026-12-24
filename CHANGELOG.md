# Changelog

This project follows [Semantic Versioning](https://semver.org/).

## 0.2.0 - 2026-12-24

- **Breaking:** requires Python 3.12 or newer, and uv instead of Poetry.
- Works with SQLAlchemy 2, pandas 3 and current pyarrow and scikit-learn. The newer
  scikit-learn groups trips differently, and batch hashes change: loading again a
  file that an older version processed adds its trips a second time.
- Fixes the default database path on Linux.
- Adds tests for the three applications.
