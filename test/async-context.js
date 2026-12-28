'use strict';

var assert = require('assert');
var domain = require('domain');
var EventEmitter = require('events').EventEmitter;
var fs = require('fs');
var path = require('path');
var vm = require('vm');
var AsyncLock = require('../');
var hooks = typeof process.getBuiltinModule === 'function' ? process.getBuiltinModule('async_hooks') : null;
var source = fs.readFileSync(path.join(__dirname, '../lib/index.js'), 'utf8');

function completed(err) { assert.ifError(err); }

function hold(lock, key) {
	var release;
	lock.acquire(key, function (done) { release = done; }, completed);
	return release;
}

// Deliberately invoke timers in the ticking caller's context, not the registration context.
function clockedLock() {
	var timers = [];
	var context = vm.createContext({
		process: process,
		Promise: Promise,
		setTimeout: function (fn, delay) { timers.push({ fn: fn, delay: delay }); return timers.length; },
		clearTimeout: function (id) { timers[id - 1] = null; }
	});
	vm.runInContext(source, context);
	return {
		AsyncLock: context.AsyncLock,
		fire: function (delay) {
			timers.slice().forEach(function (timer, index) {
				if (timer && timers[index] === timer && timer.delay === delay) {
					timers[index] = null;
					timer.fn();
				}
			});
		},
		pending: function () { return timers.filter(function (timer) { return timer; }).length; }
	};
}

function inDomain(d, fn) {
	if (d) d.enter();
	try { return fn(); } finally { if (d) d.exit(); }
}

describe('Async context preservation', function () {
	var storage;
	var otherStorage;
	before(function () { if (!hooks) this.skip(); });
	beforeEach(function () {
		storage = new hooks.AsyncLocalStorage();
		otherStorage = new hooks.AsyncLocalStorage();
	});
	afterEach(function () {
		if (storage) storage.disable();
		if (otherStorage) otherStorage.disable();
	});

	[false, true].forEach(function (skipQueue) {
		it('isolates competing single-key workers and callbacks (skipQueue: ' + skipQueue + ')', function () {
			var lock = new AsyncLock();
			var release = storage.run('holder', function () { return hold(lock, 'key'); });
			var seen = [];
			['first', undefined, 'last'].forEach(function (value) {
				storage.run(value, function () {
					otherStorage.run(value === undefined ? undefined : 'trace-' + value, function () {
						lock.acquire('key', function (done) {
							seen.push(['worker', storage.getStore(), otherStorage.getStore()]);
							done(null, value);
						}, function (err, result) {
							seen.push(['callback', storage.getStore(), otherStorage.getStore(), err, result, arguments.length]);
						}, { skipQueue: skipQueue && value === 'last' });
					});
				});
			});
			storage.run('releaser', function () {
				otherStorage.run('releaser-trace', function () {
					release();
					assert.strictEqual(storage.getStore(), 'releaser');
					assert.strictEqual(otherStorage.getStore(), 'releaser-trace');
				});
			});
			var expected = [];
			(skipQueue ? ['last', 'first', undefined] : ['first', undefined, 'last']).forEach(function (value) {
				var trace = value === undefined ? undefined : 'trace-' + value;
				expected.push(['worker', value, trace], ['callback', value, trace, null, value, 2]);
			});
			assert.deepStrictEqual(seen, expected);
			assert.strictEqual(lock.isBusy(), false);
		});
	});

	['key', ['a', 'b', 'c'], []].forEach(function (keys) {
		[undefined, 'caller'].forEach(function (value) {
			it('restores an uncontended completion called elsewhere: ' + JSON.stringify(keys) + ', ' + value, function () {
				var lock = new AsyncLock();
				var finish;
				var seen = [];
				storage.run(value, function () {
					lock.acquire(keys, function (done) {
						seen.push(storage.getStore());
						finish = done;
					}, function (err, result) {
						seen.push(storage.getStore(), err, result, arguments.length);
					});
				});
				storage.run('external', function () {
					finish(null, 42);
					assert.strictEqual(storage.getStore(), 'external');
					finish(null, 43);
				});
				assert.deepStrictEqual(seen, [value, value, null, 42, 2]);
				assert.strictEqual(lock.isBusy(), false);
			});
		});

		[false, true].forEach(function (contended) {
			it('keeps completion capture separate from worker enterWith: ' + JSON.stringify(keys) + ', queued: ' + contended, function () {
				var lock = new AsyncLock();
				var release = contended && (typeof keys === 'string' || keys.length) ?
					hold(lock, typeof keys === 'string' ? keys : keys[0]) : function () {};
				var seen = [];
				storage.run('caller', function () {
					lock.acquire(keys, function (done) {
						seen.push(storage.getStore());
						storage.enterWith('worker changed');
						done();
						seen.push(storage.getStore());
					}, function (err) {
						seen.push(err, storage.getStore());
						storage.enterWith('callback changed');
					});
				});
				storage.run('external', function () {
					release();
					assert.strictEqual(storage.getStore(), 'external');
				});
				assert.deepStrictEqual(seen, ['caller', undefined, 'caller', 'worker changed']);
				assert.strictEqual(lock.isBusy(), false);
			});
		});

		['callback', 'returning'].forEach(function (workerMode) {
			it('preserves native Promise worker and registration contexts: ' + JSON.stringify(keys) + ', ' + workerMode, function () {
				var lock = new AsyncLock();
				var release = typeof keys === 'string' || keys.length ?
					hold(lock, typeof keys === 'string' ? keys : keys[0]) : function () {};
				var seen = [];
				function work() {
					seen.push(storage.getStore());
					return new Promise(function (resolve) {
						setImmediate(function () { seen.push(storage.getStore()); resolve(42); });
					});
				}
				var worker = workerMode === 'returning' ? work : function (done) {
					work().then(function (value) { done(null, value); });
				};
				var result = storage.run('submitter', function () { return lock.acquire(keys, worker); });
				var checked = storage.run('observer', function () {
					return result.then(function (value) {
						assert.strictEqual(value, 42);
						assert.strictEqual(storage.getStore(), 'observer');
						assert.deepStrictEqual(seen, ['submitter', 'submitter']);
						assert.strictEqual(lock.isBusy(), false);
					});
				});
				storage.run('releaser', release);
				return checked;
			});
		});
	});

	[undefined, 'batch'].forEach(function (value) {
		it('resumes the original batch context after waiting at each key: ' + value, function () {
			var lock = new AsyncLock();
			var keys = ['a', 'b', 'c'];
			var releases = keys.map(function (key) { return hold(lock, key); });
			var finish;
			var seen = [];
			storage.run(value, function () {
				lock.acquire(keys, function (done) { seen.push(storage.getStore()); finish = done; }, function (err) {
					seen.push(err, storage.getStore());
				});
			});
			releases.forEach(function (release, index) {
				storage.run('holder-' + index, release);
				if (index < 2) {
					assert.strictEqual(finish, undefined);
					assert.strictEqual(lock.queues[keys[index + 1]].length, 1);
				}
			});
			storage.run('external', function () { finish(); });
			assert.deepStrictEqual(seen, [value, undefined, value]);
			assert.strictEqual(lock.isBusy(), false);
		});
	});

	it('preserves an empty returning worker rejection callback signature and context', function () {
		var lock = new AsyncLock();
		var expected = new Error('worker');
		var seen;
		storage.run('caller', function () {
			lock.acquire([], function () { throw expected; }, function (err) {
				seen = [err, arguments.length, storage.getStore(), this];
			});
		});
		return Promise.resolve().then(function () {
			assert.deepStrictEqual(seen, [expected, 1, 'caller', undefined]);
		});
	});

	['worker', 'callback'].forEach(function (where) {
		it('isolates nested cross-key drains inside a restored ' + where, function () {
			var lock = new AsyncLock();
			var releaseA = hold(lock, 'a');
			var releaseB = hold(lock, 'b');
			var seen = [];
			function nested() {
				seen.push(storage.getStore());
				releaseB();
				seen.push(storage.getStore());
			}
			storage.run('a', function () {
				lock.acquire('a', function (done) {
					if (where === 'worker') nested();
					done();
				}, function (err) {
					completed(err);
					if (where === 'callback') nested();
				});
			});
			[undefined, 'b'].forEach(function (value) {
				storage.run(value, function () {
					lock.acquire('b', function (done) { seen.push(storage.getStore()); done(); }, function (err) {
						seen.push(err, storage.getStore());
					});
				});
			});
			storage.run('external', function () { releaseA(); assert.strictEqual(storage.getStore(), 'external'); });
			assert.deepStrictEqual(seen, ['a', undefined, undefined, undefined, 'b', undefined, 'b', 'a']);
			assert.strictEqual(lock.isBusy(), false);
		});
	});

	['single', 'batch'].forEach(function (mode) {
		[
			['timeout', 'AsyncLockTimeoutError', false],
			['maxPending', 'AsyncLockMaxPendingError', false],
			['maxOccupationTime', 'AsyncLockMaxOccupationTimeError', false],
			['maxOccupationTime', 'AsyncLockMaxOccupationTimeError', true],
			['maxExecutionTime', 'AsyncLockMaxExecutionTimeError', true]
		].forEach(function (limit) {
			[undefined, 'caller'].forEach(function (value) {
				it('restores ' + mode + ' ' + limit[0] + ' callback, running: ' + limit[2] + ', store: ' + value, function () {
					var clock = clockedLock();
					var lock = new clock.AsyncLock();
					var release = limit[2] ? function () {} : hold(lock, 'key');
					var keys = mode === 'batch' ? ['outer', 'key'] : 'key';
					var finish;
					var seen = [];
					var options = {};
					options[limit[0]] = limit[0] === 'maxPending' ? 0 : 10;
					storage.run(value, function () {
						lock.acquire(keys, function (done) { finish = done; }, function (err) {
							seen.push(storage.getStore(), err, arguments.length);
						}, options);
					});
					storage.run('timer', function () { clock.fire(10); assert.strictEqual(storage.getStore(), 'timer'); });
					assert.strictEqual(seen.length, 3);
					assert.strictEqual(seen[0], value);
					assert(seen[1] instanceof clock.AsyncLock[limit[1]]);
					assert.strictEqual(seen[2], 2);
					if (finish) {
						assert.strictEqual(lock.isBusy(), limit[0] === 'maxOccupationTime');
						storage.run('late done', function () { finish(); finish(); });
					} else {
						assert.strictEqual(limit[2], false);
						if (mode === 'batch') assert.strictEqual(lock.isBusy('outer'), false);
					}
					release();
					assert.strictEqual(lock.isBusy(), false);
					assert.strictEqual(seen.length, 3);
					assert.strictEqual(clock.pending(), 0);
				});
			});
		});
	});

	it('restores batch notification after a handover reaches maxPending on a later key', function () {
		var lock = new AsyncLock();
		var releaseA = hold(lock, 'a');
		var releaseB = hold(lock, 'b');
		var options = {};
		var seen = [];
		storage.run('batch', function () {
			lock.acquire(['a', 'b'], function (done) { seen.push('unexpected worker'); done(); }, function (err) {
				seen.push(storage.getStore(), err);
			}, options);
		});
		options.maxPending = 0;
		storage.run('holder', releaseA);
		assert.strictEqual(seen.length, 2);
		assert.strictEqual(seen[0], 'batch');
		assert(seen[1] instanceof AsyncLock.AsyncLockMaxPendingError);
		assert.strictEqual(seen[1].key, 'b');
		releaseB();
		assert.strictEqual(lock.isBusy(), false);
	});

	['maxOccupationTime', 'maxExecutionTime'].forEach(function (limit) {
		it('restores an outer batch timer after handover while waiting for the next key: ' + limit, function () {
			var clock = clockedLock();
			var lock = new clock.AsyncLock();
			var releaseA = hold(lock, 'a');
			var releaseB = hold(lock, 'b');
			var options = {};
			options[limit] = 10;
			var seen = [];
			storage.run('batch', function () {
				lock.acquire(['a', 'b'], function (done) { seen.push('unexpected'); done(); }, function (err) {
					seen.push(storage.getStore(), err.key);
				}, options);
			});
			storage.run('holder', releaseA);
			storage.run('timer', function () { clock.fire(10); });
			assert.deepStrictEqual(seen, ['batch', 'a']);
			assert.strictEqual(lock.isBusy('a'), false);
			assert.strictEqual(lock.queues.b.length, 0);
			releaseB();
			assert.strictEqual(lock.isBusy(), false);
		});
	});

	it('keeps reserved batch timeout and replacement contexts separate inside the holder callback', function () {
		var clock = clockedLock();
		var lock = new clock.AsyncLock();
		var finish;
		var seen = [];
		storage.run('holder', function () {
			lock.acquire(['a', 'b'], function (done) { finish = done; }, function (err) {
				seen.push(err, storage.getStore());
				clock.fire(10);
				seen.push(storage.getStore());
			});
		});
		storage.run('cancelled', function () {
			lock.acquire(['outer', 'b'], function (done) { seen.push('unexpected'); done(); }, function (err) {
				seen.push(storage.getStore(), err.name);
			}, { timeout: 10 });
		});
		storage.run(undefined, function () {
			lock.acquire('b', function (done) { seen.push(storage.getStore()); done(); }, function (err) {
				seen.push(err, storage.getStore());
			});
		});
		storage.run('external', finish);
		assert.deepStrictEqual(seen, [undefined, 'holder', 'cancelled', 'AsyncLockTimeoutError', 'holder', undefined, undefined, undefined]);
		assert.strictEqual(lock.isBusy(), false);
		assert.strictEqual(clock.pending(), 0);
	});

	['key', ['outer', 'key'], []].forEach(function (keys) {
		it('restores rejecting native Promise workers and observer context: ' + JSON.stringify(keys), function () {
			var lock = new AsyncLock();
			var release = typeof keys === 'string' || keys.length ? hold(lock, 'key') : function () {};
			var expected = new Error('worker');
			var seen;
			var result = storage.run('caller', function () {
				return lock.acquire(keys, function () { seen = storage.getStore(); return Promise.reject(expected); });
			});
			var checked = storage.run('observer', function () {
				return result.then(function () { assert.fail('Expected rejection'); }, function (err) {
					assert.strictEqual(err, expected);
					assert.strictEqual(seen, 'caller');
					assert.strictEqual(storage.getStore(), 'observer');
					assert.strictEqual(lock.isBusy(), false);
				});
			});
			storage.run('external', release);
			return checked;
		});
	});

	['key', ['outer', 'key'], []].forEach(function (keys) {
		[false, true].forEach(function (rejecting) {
			it('settles synchronous custom promises in the caller context: ' + JSON.stringify(keys) + ', reject: ' + rejecting, function () {
				var observed = [];
				function SynchronousPromise(executor) {
					var handler;
					var value;
					var settled = false;
					function settle(result) {
						if (settled) return;
						settled = true;
						value = result;
						observed.push(['settle', storage.getStore(), result]);
						if (handler) handler(result);
					}
					executor(settle, settle);
					this.then = function (fn) { handler = fn; if (settled) handler(value); };
				}
				var lock = new AsyncLock({ Promise: SynchronousPromise });
				var finish;
				var result = storage.run('caller', function () {
					return lock.acquire(keys, function (done) { finish = done; });
				});
				result.then(function (value) { observed.push(['handler', storage.getStore(), value]); });
				var value = rejecting ? new Error('worker error') : 42;
				storage.run('external', function () { finish(rejecting ? value : null, value); });
				assert.deepStrictEqual(observed, [['settle', 'caller', value], ['handler', 'caller', value]]);
				assert.strictEqual(lock.isBusy(), false);
			});
		});
	});

	[['Bluebird', require('bluebird')], ['Q', require('q').Promise]].forEach(function (implementation) {
		['key', ['outer', 'key'], []].forEach(function (keys) {
			it('preserves workers, callbacks and settlement with ' + implementation[0] + ': ' + JSON.stringify(keys), function () {
				var seen = [];
				var settlements = [];
				var PromiseImpl = implementation[1];
				function ObservedPromise(executor) {
					return new PromiseImpl(function (resolve, reject) {
						executor(function (value) {
							settlements.push(storage.getStore());
							resolve(value);
						}, reject);
					});
				}
				ObservedPromise.resolve = function (value) { return PromiseImpl.resolve(value); };
				ObservedPromise.reject = function (error) { return PromiseImpl.reject(error); };
				var lock = new AsyncLock({ Promise: ObservedPromise });
				var release = typeof keys === 'string' || keys.length ? hold(lock, 'key') : function () {};
				var callbackDone = new Promise(function (resolve, reject) {
					storage.run('callback caller', function () {
						lock.acquire(keys, function () {
							seen.push(storage.getStore());
							return PromiseImpl.resolve(41);
						}, function (err, value) {
							seen.push(storage.getStore());
							if (err) reject(err);
							else resolve(value);
						});
					});
				});
				var result = storage.run('promise caller', function () {
					return lock.acquire(keys, function () { seen.push(storage.getStore()); return PromiseImpl.resolve(42); });
				});
				storage.run('external', release);
				return Promise.all([callbackDone, result]).then(function (values) {
					assert.deepStrictEqual(values, [41, 42]);
					assert.strictEqual(seen.filter(function (value) { return value === 'callback caller'; }).length, 2);
					assert.strictEqual(seen.filter(function (value) { return value === 'promise caller'; }).length, 1);
					assert.deepStrictEqual(settlements, ['promise caller']);
					assert.strictEqual(lock.isBusy(), false);
				});
			});
		});
	});

	it('keeps domain ownership separate from ALS identity, including reentry and domainless work', function () {
		var lock = new AsyncLock({ domainReentrant: true });
		var d = domain.create();
		var seen = [];
		var release;
		inDomain(d, function () {
			storage.run('holder', function () { release = hold(lock, 'key'); });
			storage.run('reentrant', function () {
				lock.acquire(['key', 'other'], function (done) {
					seen.push([storage.getStore(), process.domain, lock.domains.key]);
					done();
				}, completed);
			});
		});
		storage.run('outsider', function () {
			lock.acquire('key', function (done) {
				seen.push([storage.getStore(), process.domain || null, new EventEmitter().domain || null]);
				done();
			}, completed);
		});
		assert.deepStrictEqual(seen, [['reentrant', d, d]]);
		assert.strictEqual(lock.domains.key, d);
		inDomain(d, function () {
			storage.run('external', function () {
				release();
				assert.strictEqual(process.domain, d);
				assert.strictEqual(storage.getStore(), 'external');
			});
		});
		assert.deepStrictEqual(seen, [['reentrant', d, d], ['outsider', null, null]]);
		assert.strictEqual(lock.isBusy(), false);
	});

	['key', ['other', 'key']].forEach(function (keys) {
		it('restores nested domains and ALS when worker and completion throw: ' + JSON.stringify(keys), function () {
			var lock = new AsyncLock({ domainReentrant: true });
			var outer = domain.create();
			var holder = domain.create();
			var waiter = domain.create();
			var release = inDomain(holder, function () { return hold(lock, 'key'); });
			var workerError = new Error('worker');
			var callbackError = new Error('callback');
			var seen = [];
			inDomain(waiter, function () {
				storage.run('waiter', function () {
					lock.acquire(keys, function (done) {
						seen.push(storage.getStore(), process.domain);
						var emitter = new EventEmitter();
						emitter.on('work', function () { throw workerError; });
						emitter.emit('work');
						done();
					}, function (err) { seen.push(storage.getStore(), err); throw callbackError; });
				});
			});
			inDomain(outer, function () {
				inDomain(holder, function () {
					storage.run('external', function () {
						assert.throws(release, function (err) { return err === callbackError; });
						assert.strictEqual(storage.getStore(), 'external');
						assert.strictEqual(process.domain, holder);
						assert.strictEqual(domain.active, holder);
					});
				});
				assert.strictEqual(process.domain, outer);
			});
			assert.deepStrictEqual(seen, ['waiter', waiter, 'waiter', workerError]);
			assert.strictEqual(lock.isBusy(), false);
		});
	});

	it('allows opting out of worker and completion context capture', function () {
		var lock = new AsyncLock({ preserveAsyncContext: false });
		var release = hold(lock, 'key');
		var seen = [];
		storage.run('caller', function () {
			lock.acquire('key', function (done) { seen.push(storage.getStore()); done(); }, function (err) {
				seen.push(err, storage.getStore());
			});
		});
		storage.run('external', release);
		assert.deepStrictEqual(seen, ['external', undefined, 'external']);
	});

	it('falls back to legacy context handover without process.getBuiltinModule', function () {
		var context = vm.createContext({ process: {}, module: { exports: {} }, Promise: Promise });
		vm.runInContext(source, context);
		var lock = new context.module.exports();
		var release = hold(lock, 'key');
		var seen = [];
		storage.run('caller', function () {
			lock.acquire('key', function (done) { seen.push(storage.getStore()); done(); }, function (err) {
				seen.push(err, storage.getStore());
			});
		});
		storage.run('external', release);
		assert.deepStrictEqual(seen, ['external', undefined, 'external']);
	});

	['key', ['a', 'b'], []].forEach(function (keys) {
		it('restores a manually assigned releasing domain after completion: ' + JSON.stringify(keys), function () {
			var lock = new AsyncLock({ domainReentrant: true });
			var caller = domain.create();
			var outer = domain.create();
			var manual = domain.create();
			var finish;
			inDomain(caller, function () {
				storage.run('caller', function () {
					lock.acquire(keys, function (done) { finish = done; }, completed);
				});
			});
			var restored;
			inDomain(outer, function () {
				process.domain = manual;
				storage.run('external', finish);
				restored = [process.domain, domain.active];
				process.domain = outer;
			});
			assert.deepStrictEqual(restored, [manual, outer]);
			assert.strictEqual(lock.isBusy(), false);
		});

		it('keeps caller domain untouched and restores ALS when an externally triggered completion callback throws: ' + JSON.stringify(keys), function () {
			var lock = new AsyncLock({ domainReentrant: true });
			var outer = domain.create();
			var caller = domain.create();
			var finish;
			var seen;
			var callbackDomain;
			var expected = new Error('callback listener');
			inDomain(caller, function () {
				storage.run('caller', function () {
					lock.acquire(keys, function (done) { finish = done; }, function () {
						seen = storage.getStore();
						callbackDomain = process.domain;
						throw expected;
					});
				});
			});
			inDomain(outer, function () {
				storage.run('external', function () {
					assert.throws(finish, function (err) { return err === expected; });
					assert.strictEqual(storage.getStore(), 'external');
					assert.strictEqual(process.domain, outer);
					assert.strictEqual(domain.active, outer);
				});
			});
			assert.strictEqual(seen, 'caller');
			assert.strictEqual(callbackDomain, outer);
			assert.strictEqual(lock.isBusy(), false);
		});
	});

	it('destroys resources exactly once after their scopes exit, even when hooks retain them', function () {
		var records = {};
		var invalid = [];
		var hook = hooks.createHook({
			init: function (id, type, trigger, resource) {
				if (type === 'AsyncLock') records[id] = { resource: resource, depth: 0, destroyed: 0 };
			},
			before: function (id) { if (records[id]) records[id].depth++; },
			after: function (id) { if (records[id]) records[id].depth--; },
			destroy: function (id) {
				if (records[id]) {
					records[id].destroyed++;
					if (records[id].depth !== 0) invalid.push(id);
				}
			}
		});
		hook.enable();
		var results = [];
		try {
			var lock = new AsyncLock();
			['key', ['a', 'b', 'c'], []].forEach(function (keys) {
				var before = Object.keys(records).length;
				lock.acquire(keys, function (done) { done(); }, completed);
				assert.strictEqual(Object.keys(records).length - before, 1, 'one completion resource, no resource per batch key');
				var promiseLock = new AsyncLock();
				results.push(promiseLock.acquire(keys, function () { throw new Error('worker'); }).then(function () {
					assert.fail('Expected rejection');
				}, function (err) {
					assert.strictEqual(err.message, 'worker');
					assert.strictEqual(promiseLock.isBusy(), false);
				}));
			});
			var release = hold(lock, 'queued');
			lock.acquire('queued', function (done) { done(); }, completed);
			lock.acquire(['queued', 'last'], function (done) { done(); }, completed);
			release();
			assert.strictEqual(lock.isBusy(), false);
			var expected = new Error('completion');
			var finish;
			lock.acquire('throwing', function (done) { finish = done; }, function () { throw expected; });
			assert.throws(finish, function (err) { return err === expected; });
			['timeout', 'maxOccupationTime', 'maxExecutionTime', 'maxPending'].forEach(function (limit) {
				var clock = clockedLock();
				var timed = new clock.AsyncLock();
				var release = hold(timed, 'busy');
				var options = {};
				options[limit] = limit === 'maxPending' ? 0 : 10;
				timed.acquire(['free', 'busy'], function (done) { assert.fail('Cancelled worker'); done(); }, function () {}, options);
				clock.fire(10);
				release();
				assert.strictEqual(timed.isBusy(), false);
			});
		} catch (error) {
			hook.disable();
			throw error;
		}
		return Promise.all(results).then(function () {
			return new Promise(function (resolve) { setImmediate(function () { setImmediate(resolve); }); });
		}).then(function () {
			hook.disable();
			assert(Object.keys(records).length > 20);
			assert.deepStrictEqual(invalid, []);
			Object.keys(records).forEach(function (id) {
				assert.strictEqual(records[id].depth, 0, 'unfinished scope ' + id);
				assert.strictEqual(records[id].destroyed, 1, 'destroy count for ' + id);
			});
		}, function (err) { hook.disable(); throw err; });
	});

	it('bounds storage across 30000 handovers with distinct contexts and maxPending 1', function () {
		var lock = new AsyncLock({ maxPending: 1 });
		var release = hold(lock, 'key');
		var runs = 0;
		var notifications = 0;
		var failures = [];
		var peakRetained = 0;
		var peakLength = 0;
		function enqueue(index) {
			storage.run(index % 2 ? index : undefined, function () {
				var expected = storage.getStore();
				lock.acquire('key', function (done) {
					runs++;
					if (storage.getStore() !== expected) failures.push(index);
					if (index < 30000) enqueue(index + 1);
					done();
					peakLength = Math.max(peakLength, lock._queuesToDrain.length);
					peakRetained = Math.max(peakRetained, lock._queuesToDrain.filter(function (entry) { return entry; }).length);
				}, function (err) {
					notifications++;
					if (err || storage.getStore() !== expected) failures.push(err || index);
				});
			});
		}
		enqueue(1);
		storage.run('external', release);
		assert.strictEqual(runs, 30000);
		assert.strictEqual(notifications, 30000);
		assert.deepStrictEqual(failures, []);
		assert(peakLength <= 1024);
		assert(peakRetained <= 1);
		assert.strictEqual(lock.isBusy(), false);
		assert.deepStrictEqual(lock._queuesToDrain, []);
		assert.strictEqual(lock._drainDepth, 0);
	});

	it('does not switch process.domain when domainReentrant is false', function () {
		var lock = new AsyncLock({ domainReentrant: false });
		var submitter = domain.create();
		var releaser = domain.create();
		var release;
		var cbSeen;
		var queuedWorkerSeen;
		var queuedCbSeen;

		submitter.run(function () {
			storage.run('holder', function () {
				lock.acquire('key', function (done) {
					release = done;
				}, function (err) {
					assert.ifError(err);
					var emitter = new EventEmitter();
					cbSeen = {
						store: storage.getStore(),
						isSubmitter: process.domain === submitter,
						isReleaser: process.domain === releaser,
						emitterIsReleaser: emitter.domain === releaser
					};
				});
			});
			storage.run('waiter', function () {
				lock.acquire('key', function (done) {
					queuedWorkerSeen = {
						store: storage.getStore(),
						isSubmitter: process.domain === submitter,
						isReleaser: process.domain === releaser
					};
					done(null, 'ok');
				}, function (err, ret) {
					assert.ifError(err);
					assert.strictEqual(ret, 'ok');
					queuedCbSeen = {
						store: storage.getStore(),
						isSubmitter: process.domain === submitter,
						isReleaser: process.domain === releaser
					};
				});
			});
		});

		releaser.run(function () {
			storage.run('releaser', function () {
				release();
			});
		});

		assert.deepStrictEqual(cbSeen, {
			store: 'holder',
			isSubmitter: false,
			isReleaser: true,
			emitterIsReleaser: true
		});
		assert.deepStrictEqual(queuedWorkerSeen, {
			store: 'waiter',
			isSubmitter: false,
			isReleaser: true
		});
		assert.deepStrictEqual(queuedCbSeen, {
			store: 'waiter',
			isSubmitter: false,
			isReleaser: true
		});
		assert.strictEqual(lock.isBusy(), false);
	});

	it('keeps completion callback domain untouched under domainReentrant true', function () {
		var lock = new AsyncLock({ domainReentrant: true });
		var submitter = domain.create();
		var releaser = domain.create();
		var release;
		var cbSeen;
		var queuedWorkerSeen;
		var queuedCbSeen;

		submitter.run(function () {
			storage.run('holder', function () {
				lock.acquire('key', function (done) {
					release = done;
				}, function (err) {
					assert.ifError(err);
					cbSeen = {
						store: storage.getStore(),
						isSubmitter: process.domain === submitter,
						isReleaser: process.domain === releaser
					};
				});
			});
			storage.run('waiter', function () {
				lock.acquire('key', function (done) {
					queuedWorkerSeen = {
						store: storage.getStore(),
						isSubmitter: process.domain === submitter,
						isReleaser: process.domain === releaser
					};
					done();
				}, function (err) {
					assert.ifError(err);
					queuedCbSeen = {
						store: storage.getStore(),
						isSubmitter: process.domain === submitter,
						isReleaser: process.domain === releaser
					};
				});
			});
		});

		releaser.run(function () {
			storage.run('releaser', function () {
				release();
			});
		});

		assert.deepStrictEqual(cbSeen, {
			store: 'holder',
			isSubmitter: false,
			isReleaser: true
		});
		assert.deepStrictEqual(queuedWorkerSeen, {
			store: 'waiter',
			isSubmitter: true,
			isReleaser: false
		});
		assert.deepStrictEqual(queuedCbSeen, {
			store: 'waiter',
			isSubmitter: true,
			isReleaser: false
		});
		assert.strictEqual(lock.isBusy(), false);
	});

	it('destroys batch AsyncResource if a custom Promise constructor throws synchronously', function () {
		var created = 0;
		var destroyed = 0;
		var ids = Object.create(null);
		var hook = hooks.createHook({
			init: function (id, type) {
				if (type === 'AsyncLock') {
					ids[id] = true;
					created++;
				}
			},
			destroy: function (id) {
				if (ids[id]) destroyed++;
			}
		}).enable();

		function ThrowingPromise() {
			throw new Error('constructor failed');
		}

		try {
			assert.throws(function () {
				new AsyncLock({ Promise: ThrowingPromise }).acquire([], function () { return 1; });
			}, /constructor failed/);
			assert.throws(function () {
				new AsyncLock({ Promise: ThrowingPromise }).acquire(['a', 'b'], function () { return 1; });
			}, /constructor failed/);
		} catch (err) {
			hook.disable();
			throw err;
		}

		return new Promise(function (resolve) {
			setImmediate(function () {
				hook.disable();
				assert.strictEqual(created, 2);
				assert.strictEqual(destroyed, 2);
				resolve();
			});
		});
	});
});
