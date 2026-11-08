const test = require('node:test');
const assert = require('node:assert/strict');
const { closeDisabledUserConnections, isAccountDisabled, reconcileAccountAccess, tokenSubject } = require('../dist/accountAccess.js');

test('disabled account event closes only matching sockets and repeated events are safe', () => {
  const closed = [];
  const rooms = new Map([
    ['roadmap-1', new Map([
      ['socket-a', { userId: 'disabled', name: 'A', connection: { close: (event) => closed.push(['a', event]) } }],
      ['socket-b', { userId: 'active', name: 'B', connection: { close: (event) => closed.push(['b', event]) } }],
    ])],
    ['roadmap-2', new Map([
      ['socket-c', { userId: 'disabled', name: 'C', connection: { close: (event) => closed.push(['c', event]) } }],
    ])],
  ]);

  assert.equal(closeDisabledUserConnections(rooms, 'disabled'), 2);
  assert.equal(closeDisabledUserConnections(rooms, 'disabled'), 0);
  assert.deepEqual(closed.map(([id]) => id).sort(), ['a', 'c']);
  assert.equal(closed[0][1].reason, 'account-disabled');
  assert.equal(rooms.get('roadmap-1').size, 1);
  assert.equal(rooms.has('roadmap-2'), false);
});

test('existing message gate rejects disabled users without affecting active users', () => {
  const disabled = new Set(['removed-user']);
  assert.equal(isAccountDisabled('removed-user', disabled), true);
  assert.equal(isAccountDisabled('active-user', disabled), false);
  assert.equal(isAccountDisabled(undefined, disabled), false);
});

test('Redis reconnect reconciliation keeps active users and closes inactive or unverifiable sockets', async () => {
  const closed = [];
  const rooms = new Map([['roadmap', new Map([
    ['active-socket', { userId: 'active', name: 'Active', connection: { close: () => closed.push('active') } }],
    ['removed-socket', { userId: 'removed', name: 'Removed', connection: { close: () => closed.push('removed') } }],
    ['unknown-socket', { userId: 'unknown', name: 'Unknown', connection: { close: () => closed.push('unknown') } }],
  ])]]);
  const disabledUsers = new Set();

  const closedCount = await reconcileAccountAccess(rooms, disabledUsers, async userId => {
    if (userId === 'unknown') throw new Error('profile unavailable');
    return userId === 'active';
  });

  assert.equal(closedCount, 2);
  assert.deepEqual(closed.sort(), ['removed', 'unknown']);
  assert.equal(isAccountDisabled('removed', disabledUsers), true);
  assert.equal(isAccountDisabled('unknown', disabledUsers), true);
  assert.equal(isAccountDisabled('active', disabledUsers), false);
  assert.deepEqual([...rooms.get('roadmap').keys()], ['active-socket']);
});

test('JWT subject extraction is defensive and uses the subject claim', () => {
  const payload = Buffer.from(JSON.stringify({ sub: 'user-123' })).toString('base64url');
  assert.equal(tokenSubject(`header.${payload}.signature`), 'user-123');
  assert.equal(tokenSubject('broken-token'), undefined);
});
