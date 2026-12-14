# Expands the Hive EEST shard rows into the job matrix.
#
# WireX rows are derived from the consume-enginex rows so fork routing stays in
# one place: a derived row runs the same fixtures through the wirex consumer with
# the same sim filter, runner and flags, and only its own failure allowance.
#
# $workflow_ref is github.workflow_ref. The github context of a reusable workflow
# belongs to its caller, so its path tells whether Hive EEST runs directly.
# $skip_devnet is SKIP_DEVNET_SHARDS; "true" drops the devnet rows.

def wirex:
	.sim = "consume-wirex"
	| .shard = "wirex-" + .shard
	| .["max-failures"] = (.["wirex-max-failures"] // 0);

. as $rows
| (if ($workflow_ref | test("/\\.github/workflows/test-hive-eest\\.yml@")) then
	[$rows[] | select(.sim == "consume-enginex") | wirex]
else
	[]
end) as $wirex
| ($rows + $wirex)
| map(select($skip_devnet != "true" or .["fixtures-tarball"] != "eest_devnet") | del(.["wirex-max-failures"]))
