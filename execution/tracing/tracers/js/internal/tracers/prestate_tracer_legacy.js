// Copyright 2017 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
// This file is part of Erigon.
//
// Erigon is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// Erigon is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with Erigon. If not, see <http://www.gnu.org/licenses/>.

// prestateTracer outputs sufficient information to create a local execution of
// the transaction from a custom assembled genesis block.
{
	// prestate is the genesis that we're building.
	prestate: {},

	// absent holds the accounts that did not exist when first read. An empty allocation
	// would create them in a replay, which changes gas that prices account existence, as a
	// call or SELFDESTRUCT to them does before EIP-161.
	absent: {},

	// lookupAccount injects the specified account into the prestate object.
	lookupAccount: function(addr, db) {
		var acc = toHex(addr);
		if (this.prestate[acc] === undefined) {
			if (!db.exists(addr)) {
				this.absent[acc] = true;
			}
			this.prestate[acc] = {
				balance: '0x' + db.getBalance(addr).toString(16),
				nonce: db.getNonce(addr),
				code: toHex(db.getCode(addr)),
				storage: {}
			};
		}
	},

	// lookupStorage injects the specified storage entry of the given account into
	// the prestate object.
	lookupStorage: function(addr, key, db) {
		var acc = toHex(addr);
		var idx = toHex(key);

		if (this.prestate[acc].storage[idx] === undefined) {
			this.prestate[acc].storage[idx] = toHex(db.getState(addr, key));
		}
	},

	// txStart is invoked before the transaction changes any state.
	txStart: function(addrs, db) {
		for (var i = 0; i < addrs.length; i++) {
			this.lookupAccount(addrs[i], db);
		}
	},

	// result is invoked when all the opcodes have been iterated over and returns
	// the final result of the tracing.
	result: function(ctx, db) {
		var prestate = {};
		for (var acc in this.prestate) {
			if (!this.absent[acc]) {
				prestate[acc] = this.prestate[acc];
			}
		}
		return prestate;
	},

	accountRead: function(addr, db, ctx) {
		this.lookupAccount(addr, db);
	},

	storageAccess: function(addr, slot, db, ctx) {
		this.lookupAccount(addr, db);
		this.lookupStorage(addr, slot, db);
	},

	// step is invoked for every opcode that the VM executes.
	step: function(log, db) {
		this.lookupAccount(log.contract.getAddress(), db);
		// The gas of an opcode can read the state it names before the opcode runs out of gas,
		// so a faulted step still reads it, when the stack holds the operands.
		var operands = log.stack.length();
		var faulted = log.getError() !== undefined;
		// Whenever new state is accessed, add it to the prestate
		switch (log.op.toString()) {
			case "EXTCODECOPY": case "EXTCODESIZE": case "EXTCODEHASH": case "BALANCE": case "SELFDESTRUCT":
				if (operands < 1) break;
				this.lookupAccount(toAddress(log.stack.peek(0).toString(16)), db);
				break;
			case "CREATE":
				if (operands < 3) break;
				var from = log.contract.getAddress();
				this.lookupAccount(toContract(from, db.getNonce(from)), db);
				break;
			case "CREATE2":
				if (operands < 4) break;
				var from = log.contract.getAddress();
				// stack: salt, size, offset, endowment
				var offset = log.stack.peek(1).valueOf()
				var size = log.stack.peek(2).valueOf()
				var end = offset + size
				// Memory grows after the gas is paid: a faulted CREATE2 can name memory past the 1 MiB
				// zero padding of memory.slice. Within it, the init code past memory reads as zeros.
				if (faulted && end - log.memory.length() > 1024 * 1024) break;
				this.lookupAccount(toContract2(from, log.stack.peek(3).toString(16), log.memory.slice(offset, end)), db);
				break;
			case "CALL": case "CALLCODE": case "DELEGATECALL": case "STATICCALL":
				if (operands < 2) break;
				this.lookupAccount(toAddress(log.stack.peek(1).toString(16)), db);
				break;
			case 'SSTORE': case 'SLOAD':
				if (operands < 1) break;
				this.lookupStorage(log.contract.getAddress(), toWord(log.stack.peek(0).toString(16)), db);
				break;
		}
	},

	// fault is invoked when the actual execution of an opcode fails.
	fault: function(log, db) { }
}
