# jcellar-bench

Use a JSON array of real slices. Each entry has a nonzero `id`, the physical
`size`, and a positive `length` starting at offset zero (at most `size`).
For verification include the 64 hexadecimal digits of SHA-256 over those
`length` bytes in every entry's `sha256`.

```sh
jcellar-bench -config mount.json -format format.json -manifest slices.json -mode rand -rounds 2 -concurrency 4
jcellar-bench -config mount.json -format format.json -manifest slices.json -verify
```

Run cold measurements before verification or use independent cache groups.
The first command measures successful reads and reports `verify_ok: null`.
The second reads every entry once in order with one worker, reports
`verified_entries` and `verify_ok: true`, and omits throughput and percentiles.
Conflicting flags and missing digests are errors. Accept verification only
with exit code zero, explicit true, and the expected entry count. Old reports
are not proof of verification. Interrupted, failed or incomplete runs exit
nonzero without a success summary. Metrics come from the mount process only.
