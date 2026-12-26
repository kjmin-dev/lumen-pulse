import type { BackupStatus, DiskUsage } from './api.js';

/** Decimal units, like `--max-disk-gb`. */
export function formatBytes(bytes: number): string {
  if (bytes >= 1e9) return `${(bytes / 1e9).toFixed(1)} GB`;
  if (bytes >= 1e6) return `${(bytes / 1e6).toFixed(0)} MB`;
  return `${Math.ceil(bytes / 1e3)} kB`;
}

export function describeDisk({ usedBytes, maxBytes }: DiskUsage): string {
  return maxBytes === null
    ? `${formatBytes(usedBytes)} on disk`
    : `${formatBytes(usedBytes)} of ${formatBytes(maxBytes)}`;
}

/** Disk use, and whether backups are running. */
export function StorageStatus({
  disk,
  backup,
}: {
  readonly disk: DiskUsage;
  readonly backup: BackupStatus | null;
}) {
  return (
    <>
      {` · ${describeDisk(disk)}`}
      {backup?.lastError && (
        <span className="text-rose-400" title={backup.lastError}>
          {' · backup failing'}
        </span>
      )}
      {backup && !backup.lastError && (
        <span
          title={
            backup.lastSuccessMs === null
              ? 'first backup in progress'
              : `last backup ${new Date(backup.lastSuccessMs).toLocaleString()}`
          }
        >
          {backup.lastSuccessMs === null ? ' · backing up' : ' · backed up'}
        </span>
      )}
    </>
  );
}
