# Security Considerations

To disclose a suspected vulnerability, follow the [private reporting instructions](../SECURITY.md).

- Store provider credentials in environment-backed secrets and never commit them to configuration files.
- The default rclone executor passes credentials through process environment variables, not command arguments, and sanitizes process diagnostics.
- Configure restrictive permissions on the spool directory. Temporary files can contain complete object bytes until cleanup or pruning.
- Durable object metadata must contain only non-secret scalar values. Never place credentials, personal data, or object content in custom metadata.
- Package events and command diagnostics sanitize known credential values, but listeners and custom extensions remain responsible for safe logging.
- Reserve `.resilient-storage/` exclusively for package probes and replication staging. Application code must not write there.
- [Adoption](adoption.md) requires versioning and tag inspection, including during later automatic failback. Restrict write access to the intended roots. A same-key metadata replacement can change modification times and trigger notifications. Protect database checkpoints and backups as sensitive: they contain object keys.
- Use private staging objects. Public access must come from intentional object ACLs or a reviewed bucket policy.
- Keep MySQL, Redis, and lock stores private to trusted application nodes and use encrypted transport to external storage providers.
- Treat `401`, `403`, invalid bucket configuration, and capacity exhaustion as fail-closed operational incidents.
- Laravel 11 compatibility is legacy-only and does not remediate its known framework advisories. Test-only dependency exceptions never belong in consumer or global Composer configuration; see [compatibility and legacy testing](compatibility.md).
