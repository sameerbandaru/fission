const VERSION = 1;

const NONCE = /^[0-9a-f]{32}$/;
const XID = /^[1-9][0-9]*$/;
const UUID_V4 = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
const UTC = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,3})?Z$/;

const COMMAND_TYPES = ['capture', 'fork', 'decision', 'destroy', 'reconcile'];
const DECISIONS = [
  'commit', 'rollback', 'extra',
  'a-commit-b-commit', 'a-rollback-b-commit', 'cancel-b-a-commit',
];
const ROLES = ['app', 'db'];
const PAYLOAD_FIELDS = {
  capture: ['name'],
  fork: ['checkpointId', 'count'],
  decision: ['branchId', 'decision'],
  destroy: ['confirm'],
  reconcile: [],
};
const COMMAND_BASE = ['version', 'requestId', 'runId', 'expectedRevision', 'type'];
const EVENT_FIELDS = ['version', 'run', 'seq', 'op', 'at', 'type', 'data'];
const SEALED_FIELDS = ['role', 'epoch', 'generation', 'tx', 'rx'];

function fail(label, message) {
  throw new TypeError(`${label}: ${message}`);
}

function requireObject(value, label) {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    fail(label, 'must be an object');
  }
  return value;
}

function requireExactFields(value, fields, label) {
  requireObject(value, label);
  for (const field of fields) {
    if (!Object.hasOwn(value, field)) {
      fail(label, `missing field "${field}"`);
    }
  }
  for (const field of Object.keys(value)) {
    if (!fields.includes(field)) {
      fail(label, `unknown field "${field}"`);
    }
  }
  return value;
}

function requireVersion(value) {
  if (typeof value !== 'number' || value !== VERSION) {
    fail('version', 'must be canonical v1');
  }
  return value;
}

function requireString(value, label) {
  if (typeof value !== 'string' || value.trim().length === 0) {
    fail(label, 'must be a non-empty string');
  }
  return value;
}

function requireInteger(value, label, min, max = Number.MAX_SAFE_INTEGER) {
  if (typeof value !== 'number' || !Number.isInteger(value)) {
    fail(label, 'must be an integer');
  }
  if (value < min || value > max) {
    fail(label, `must be between ${min} and ${max}`);
  }
  return value;
}

function requireOneOf(value, allowed, label) {
  if (typeof value !== 'string' || !allowed.includes(value)) {
    fail(label, `must be one of ${allowed.join(', ')}`);
  }
  return value;
}

function requirePattern(value, pattern, label, description) {
  if (typeof value !== 'string' || !pattern.test(value)) {
    fail(label, `must be ${description}`);
  }
  return value;
}

export function validateDebit(value) {
  return requireInteger(value, 'debit', 1, 800);
}

export function validateProof(value) {
  requireExactFields(
    value,
    ['version', 'appPid', 'nonce', 'backendPid', 'xid', 'tempUuid', 'balance'],
    'proof',
  );
  requireVersion(value.version);
  requireInteger(value.appPid, 'proof.appPid', 1);
  requirePattern(value.nonce, NONCE, 'proof.nonce', '32 lowercase hex characters');
  requireInteger(value.backendPid, 'proof.backendPid', 1);
  requirePattern(value.xid, XID, 'proof.xid', 'a positive decimal string');
  requirePattern(value.tempUuid, UUID_V4, 'proof.tempUuid', 'a v4 UUID');
  requireInteger(value.balance, 'proof.balance', 0, 1000);
  return value;
}

export function validateRun(value) {
  requireExactFields(
    value,
    [
      'version',
      'id',
      'revision',
      'phase',
      'imageDigest',
      'clusterId',
      'source',
      'nextEpoch',
      'openingAmount',
      'debit',
    ],
    'run',
  );
  requireVersion(value.version);
  requireString(value.id, 'run.id');
  requireInteger(value.revision, 'run.revision', 0);
  requireString(value.phase, 'run.phase');
  requireString(value.imageDigest, 'run.imageDigest');
  requireString(value.clusterId, 'run.clusterId');
  requireExactFields(value.source, ['app', 'db'], 'run.source');
  requireString(value.source.app, 'run.source.app');
  requireString(value.source.db, 'run.source.db');
  if (value.source.app === value.source.db) fail('run.source', 'expected distinct guests');
  requireInteger(value.nextEpoch, 'run.nextEpoch', 1);
  if (typeof value.openingAmount !== 'number' || value.openingAmount !== 1000) {
    fail('run.openingAmount', 'must be 1000');
  }
  validateDebit(value.debit);
  return value;
}

export function validateCommand(value) {
  requireObject(value, 'command');
  if (!Object.hasOwn(value, 'type')) {
    fail('command', 'missing field "type"');
  }
  requireOneOf(value.type, COMMAND_TYPES, 'command.type');
  const payloadFields = PAYLOAD_FIELDS[value.type];
  requireExactFields(value, [...COMMAND_BASE, ...payloadFields], 'command');
  requireVersion(value.version);
  requireString(value.requestId, 'command.requestId');
  requireString(value.runId, 'command.runId');
  requireInteger(value.expectedRevision, 'command.expectedRevision', 0);
  if (value.type === 'capture') {
    requireString(value.name, 'command.name');
  } else if (value.type === 'fork') {
    requireString(value.checkpointId, 'command.checkpointId');
    requireInteger(value.count, 'command.count', 1, 3);
  } else if (value.type === 'decision') {
    requireString(value.branchId, 'command.branchId');
    requireOneOf(value.decision, DECISIONS, 'command.decision');
  } else if (value.type === 'destroy') {
    requireString(value.confirm, 'command.confirm');
    if (value.confirm !== value.runId) {
      fail('command.confirm', 'must exactly match command.runId');
    }
  }
  return value;
}

export function validateEvent(value) {
  requireExactFields(value, EVENT_FIELDS, 'event');
  requireVersion(value.version);
  requireString(value.run, 'event.run');
  requireInteger(value.seq, 'event.seq', 1);
  requireString(value.op, 'event.op');
  requirePattern(value.at, UTC, 'event.at', 'a UTC timestamp');
  if (Number.isNaN(Date.parse(value.at))) {
    fail('event.at', 'must be a valid UTC timestamp');
  }
  requireString(value.type, 'event.type');
  requireObject(value.data, 'event.data');
  if (value.type === 'participant.sealed') {
    requireExactFields(value.data, SEALED_FIELDS, 'event.data');
    requireOneOf(value.data.role, ROLES, 'event.data.role');
    requireInteger(value.data.epoch, 'event.data.epoch', 1);
    requireInteger(value.data.generation, 'event.data.generation', 1);
    requireInteger(value.data.tx, 'event.data.tx', 0);
    requireInteger(value.data.rx, 'event.data.rx', 0);
  }
  return value;
}
