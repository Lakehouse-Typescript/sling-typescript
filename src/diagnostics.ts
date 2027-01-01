import type { PlannedStream } from './types.js';

/** Only use this for display labels and generated metadata, never to build requests. */
export function safeLabel(value: string) {
  return value
    .replace(/(\w+:\/\/)[^/\s?#]*@/g, '$1[redacted]@')
    .replace(
      /([?&](?:key|(?:access_|refresh_)?token|password|secret|secret_access_key|session_token|sas_token|account_key|api[_-]?key|sig(?:nature)?|x-amz-(?:signature|security-token))=)[^&#\s"']*/gi,
      '$1[redacted]',
    );
}

export function displayTask<T extends PlannedStream>(task: T): T {
  return {
    ...task,
    stream: safeLabel(task.stream),
    inputs: task.inputs.map(safeLabel),
    object: safeLabel(task.object),
  };
}
