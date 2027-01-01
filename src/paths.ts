import { realpathSync } from 'node:fs';
import { basename, dirname, join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

// Resolve existing ancestors too, so different aliases of a new output share a lock.
export function physicalPath(path: string) {
  let current = resolve(path);
  const suffix: string[] = [];
  while (true) {
    try {
      return join(realpathSync(current), ...suffix);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
      const parent = dirname(current);
      if (parent === current) throw error;
      suffix.unshift(basename(current));
      current = parent;
    }
  }
}

export function fileIdentity(path: string) {
  return pathToFileURL(physicalPath(path)).href;
}
