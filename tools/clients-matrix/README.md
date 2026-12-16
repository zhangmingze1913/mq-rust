# clients-matrix

Official RocketMQ 5.x language clients smoke tests against mq-rust gRPC (TLS).

```bash
COUNT=100 tools/clients-matrix/run-clients.sh go node python
```

The runner builds `target/debug/mq-broker`, generates a throwaway TLS certificate,
starts the broker with `--grpc-listen`/`--grpc-tls-*`, then runs each client:

| client | package | status |
|---|---|---|
| go | `github.com/apache/rocketmq-clients/golang/v5` v5.1.4 | ✅ |
| node | `rocketmq-client-nodejs` 1.1.0 | ✅ |
| python | `rocketmq-python-client` 5.1.2 | ✅ |
| csharp | NuGet `RocketMQ.Client` 5.2.1 (.NET 8) | ✅ |
| rust | crates.io `rocketmq` 5.0.0 (plaintext gRPC) | ✅ |
| java | `tools/java-matrix5` (separate runner) | ✅ |

Each client sends `COUNT` messages and then receives/ACKs them with a
SimpleConsumer, printing `*_SEND` / `*_RECV` lines; the runner exits non-zero
when a client fails. The Rust client currently speaks plaintext gRPC only:
```bash
PLAINTEXT=1 COUNT=20 tools/clients-matrix/run-clients.sh rust
```

Environment notes:
- Go: Go >= 1.24 (module toolchain auto-upgrade may download Go 1.25/1.26).
- Node.js: Node >= 16.19 (tested 18.19.1), `npm install` is run on demand. The
  test sets `sslEnabled=true` and `GRPC_DEFAULT_SSL_ROOTS_FILE_PATH=<cert>`.
- Python: install deps and the client from the `rocketmq-clients` checkout:
  ```bash
  python3 -m pip install --break-system-packages -r tools/clients-matrix/python/requirements.txt
  python3 -m pip install --break-system-packages --no-build-isolation --no-deps /path/to/rocketmq-clients/python
  ```
  The test uses `tls_enable=True` and `GRPC_DEFAULT_SSL_ROOTS_FILE_PATH`.
