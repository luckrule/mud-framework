/**
 * Absence already means none, so a present list must be non-empty. One bad
 * event refuses them all: partial delivery would publish a set no request
 * produced. Getters and Proxy traps must refuse, never escape as exceptions.
 */
import type { BufferedServerEvent, ServerEventTarget } from './events.ts';
import { describeValue, isRecord, messageOf } from './validation.ts';

export type EventListCheck =
  | { readonly ok: true; readonly events: BufferedServerEvent[] }
  | { readonly ok: false; readonly reason: string };

/** `scope` and `field` name the list in a reason, e.g. `result` and `events`. */
export function checkEventList(
  value: unknown,
  scope: string,
  field: string,
): EventListCheck {
  try {
    const events = readEvents(value, scope, field);
    return typeof events === 'string'
      ? { ok: false, reason: events }
      : { ok: true, events };
  } catch (error) {
    return {
      ok: false,
      reason: `"${scope}" field "${field}" could not be read: ${messageOf(error)}`,
    };
  }
}

export function isEventList(
  value: unknown,
): value is readonly BufferedServerEvent[] {
  return checkEventList(value, 'outcome', 'events').ok;
}

// Returning refusals keeps the catch for input-thrown values, which may resist
// even `instanceof` inspection.

function readEvents(
  value: unknown,
  scope: string,
  field: string,
): BufferedServerEvent[] | string {
  if (!Array.isArray(value) || value.length === 0) {
    return refusal(scope, field, 'a non-empty array of events', value);
  }
  const listPath = `${scope}.${field}`;
  const count = value.length;
  const events: BufferedServerEvent[] = [];
  for (let index = 0; index < count; index += 1) {
    const eventPath = `${listPath}[${index}]`;
    const element = ownElement(value, index);
    if (!isRecord(element)) {
      return refusal(listPath, eventPath, 'an object', element);
    }
    const targets = readTargets(element.targets, eventPath);
    if (typeof targets === 'string') {
      return targets;
    }
    const event = element.event;
    if (!isNonEmptyString(event)) {
      return stringRefusal(eventPath, 'event', event);
    }
    events.push({ targets, event, payload: element.payload });
  }
  return events;
}

function readTargets(
  value: unknown,
  eventPath: string,
): ServerEventTarget[] | string {
  if (!Array.isArray(value) || value.length === 0) {
    return refusal(eventPath, 'targets', 'a non-empty array of targets', value);
  }
  const listPath = `${eventPath}.targets`;
  const count = value.length;
  const targets: ServerEventTarget[] = [];
  for (let index = 0; index < count; index += 1) {
    const targetPath = `${listPath}[${index}]`;
    const element = ownElement(value, index);
    if (!isRecord(element)) {
      return refusal(listPath, targetPath, 'an object', element);
    }
    const kind = element.kind;
    if (kind === 'connection') {
      const connectionId = element.connectionId;
      if (!isNonEmptyString(connectionId)) {
        return stringRefusal(targetPath, 'connectionId', connectionId);
      }
      targets.push({ kind, connectionId });
    } else if (kind === 'session') {
      const sessionId = element.sessionId;
      if (!isNonEmptyString(sessionId)) {
        return stringRefusal(targetPath, 'sessionId', sessionId);
      }
      targets.push({ kind, sessionId });
    } else {
      return refusal(targetPath, 'kind', '"connection" or "session"', kind);
    }
  }
  return targets;
}

/** A hole reads as `undefined` instead of whatever the prototype holds. */
function ownElement(list: readonly unknown[], index: number): unknown {
  return Object.hasOwn(list, index) ? list[index] : undefined;
}

function isNonEmptyString(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0;
}

function stringRefusal(scope: string, field: string, value: unknown): string {
  return refusal(
    scope,
    field,
    typeof value === 'string' ? 'a non-empty string' : 'a string',
    value,
  );
}

function refusal(
  scope: string,
  field: string,
  expected: string,
  value: unknown,
): string {
  return `"${scope}" field "${field}" must be ${expected}, received ${describeValue(value)}`;
}
