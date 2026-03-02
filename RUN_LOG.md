# Local Run Log

## 2026-03-02 (Asia/Shanghai)

Command:

```bash
./scripts/run_local_validation.sh
```

Result summary:

- `test_dry_run_does_not_post_to_remote_sinks` ✅
- `test_end_to_end_with_mock_sinks_and_dedup` ✅
- `test_parser_helpers` ✅
- Total: `3 passed`

Smoke test (`--once --dry-run` against `127.0.0.1:59999`) produced expected local connection-refused errors and exited successfully without sending data.
