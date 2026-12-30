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

	// lookupAccount injects the specified account into the prestate object.
	lookupAccount: function(addr, db) {
		var acc = toHex(addr);
		if (this.prestate[acc] === undefined) {
			this.prestate[acc] = {
				balance: '0x' + db.getBalance(addr).toString(16),
				nonce: db.getNonce(addr),
				code: toHex(db.getCode(addr)),
				storage: {}
			};
		}
	},

	// lookupDelegate injects the delegate of an EIP-7702 delegation: a call to it runs the
	// delegate's code. The EVM follows one hop, so the delegate's own delegation is not read.
	lookupDelegate: function(addr, db) {
		var code = db.getCode(addr);
		if (code.length == 23 && code[0] == 0xef && code[1] == 0x01 && code[2] <= 0x01) {
			this.lookupAccount(code.slice(3), db);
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
		// Keep a created address that existed: a balance changes the replay, a nonce or code makes the creation collide.
		if (ctx.type == 'CREATE') {
			var to = toHex(ctx.to);
			var acc = this.prestate[to];
			if (acc !== undefined && acc.balance == '0x0' && acc.nonce == 0 && acc.code == '0x') {
				delete this.prestate[to];
			}
		}
		// Return the assembled allocations (prestate)
		return this.prestate;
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
		// No CALL step enters a top-level frame: read its delegate when it starts, after the
		// authorizations and earlier frames of the transaction have run.
		if (log.getPC() == 0 && log.getDepth() == 1) {
			this.lookupDelegate(log.contract.getAddress(), db);
		}
		// Whenever new state is accessed, add it to the prestate
		switch (log.op.toString()) {
			case "EXTCODECOPY": case "EXTCODESIZE": case "EXTCODEHASH": case "BALANCE": case "SELFDESTRUCT":
				this.lookupAccount(toAddress(log.stack.peek(0).toString(16)), db);
				break;
			case "CREATE":
				var from = log.contract.getAddress();
				this.lookupAccount(toContract(from, db.getNonce(from)), db);
				break;
			case "CREATE2":
				var from = log.contract.getAddress();
				// stack: salt, size, offset, endowment
				var offset = log.stack.peek(1).valueOf()
				var size = log.stack.peek(2).valueOf()
				var end = offset + size
				this.lookupAccount(toContract2(from, log.stack.peek(3).toString(16), log.memory.slice(offset, end)), db);
				break;
			case "CALL": case "CALLCODE": case "DELEGATECALL": case "STATICCALL":
				var callee = toAddress(log.stack.peek(1).toString(16));
				this.lookupAccount(callee, db);
				this.lookupDelegate(callee, db);
				break;
			case 'SSTORE': case 'SLOAD':
				this.lookupStorage(log.contract.getAddress(), toWord(log.stack.peek(0).toString(16)), db);
				break;
		}
	},

	// fault is invoked when the actual execution of an opcode fails.
	fault: function(log, db) { }
}
