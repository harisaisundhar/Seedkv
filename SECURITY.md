# Security

seedkv v0.1 is a research-grade store, not production-hardened. Known gaps are listed under "Security" in [docs/ISSUES.md](docs/ISSUES.md); notably, without `--tls-*` flags every port is plaintext and unauthenticated.

Please report a vulnerability privately to **harisaisundhar@gmail.com** rather than in a public issue. Include the version (`seedkv --version`), the flags, and steps to reproduce. You should get a reply within a week.
