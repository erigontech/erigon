# The eez-rollup0 devnet's L1 and deployment, a reference eez-proof-signer and
# a reference follower. Erigon runs on the host. The eez arguments add to them:
#
#   second_proof_signer_key     a second ECDSA proof system, the manager then
#                               requiring both
#   composer_sequencer_address, a reference eez-composer of the sequencer on
#   composer_sequencer_port     the host with that address and port
#   sequencer_key               a reference eez-sequencer signing its heads
#                               with that key, which posts with poster_key
#   peers                       true publishes the devp2p ports of the
#                               reference sequencer and follower, and the
#                               sequencer's signed-head overlay

ethereum_package = import_module(
    "github.com/ethpandaops/ethereum-package/main.star@199620b24ac979c676010c5a68b2893c2bce4f1f"
)

SIGNER_PORT = 50061
FOLLOWER_RPC_PORT = 19688
FOLLOWER_ENGINE_PORT = 19684
FOLLOWER_P2P_PORT = 31640
L2_RPC_PORT = 18688
L2_ENGINE_PORT = 18684
L2_P2P_PORT = 30640
EMBEDDED_L1_RPC_PORT = 18545
EMBEDDED_L1_ENGINE_PORT = 18551
L1_XCHAIN_PORT = 18999
L2_XCHAIN_PORT = 18998
BUILDER_RPC_PORT = 8645
COMPOSE_PORT = 50051
OVERLAY_PORT = 9222

# Docker Desktop and OrbStack name the host; elsewhere it is the network's
# gateway, which the kernel prints as little-endian hex.
HOST_ADDRESS = " ".join(
    [
        "HOST=$(getent ahostsv4 host.docker.internal | awk 'NR == 1 { print $1 }');",
        '[ -n "$HOST" ] || HOST=$(awk \'$2 == "00000000" { print $3; exit }\' /proc/net/route',
        "| sed -E 's/(..)(..)(..)(..)/0x\\4 0x\\3 0x\\2 0x\\1/' | xargs printf '%d.%d.%d.%d');",
    ]
)


def run(plan, args):
    eez = args.get("eez", {})
    eth_args = args["ethereum_package"]
    eth = ethereum_package.run(plan, eth_args)
    l1 = eth.all_participants[0].el_context
    chain_id = str(eth_args.get("network_params", {}).get("network_id", "7331"))
    deploy_image = eez.get("deploy_image", "eez-deploy:ci")
    poster_key = eez["poster_key"]
    signer_key = eez["proof_signer_key"]

    deploy = plan.run_sh(
        description="deploy EEZ, one ECDSA proof system and the rollup manager; generate the L2 genesis",
        image=deploy_image,
        env_vars={
            "EEZ_L1_RPC_URL": l1.rpc_http_url,
            "EEZ_L1_POSTER_KEY": poster_key,
            "EEZ_PROOF_SIGNER_KEY": signer_key,
            "EEZ_L2_RECOVERY_ADDRESS": eez["recovery_address"],
            "EEZ_DEPLOYMENTS_FILE": "/out/deployments.env",
            "EEZ_GENESIS_OUT": "/out/l2-genesis.json",
        },
        run="mkdir -p /out && bash /repo/scripts/deploy.sh",
        store=[StoreSpec(src="/out", name="eez-deployments")],
        wait="900s",
    )

    if "second_proof_signer_key" in eez:
        script = plan.upload_files(
            src="add-proof-system.sh", name="eez-add-proof-system"
        )
        plan.run_sh(
            description="add a second ECDSA proof system and set the threshold to 2",
            image=deploy_image,
            env_vars={
                "EEZ_L1_RPC_URL": l1.rpc_http_url,
                "EEZ_DEPLOY_KEY": poster_key,
                "SIGNER_KEY": eez["second_proof_signer_key"],
            },
            files={"/out": deploy.files_artifacts[0], "/scripts": script},
            run="bash /scripts/add-proof-system.sh",
            store=[StoreSpec(src="/quorum", name="eez-quorum")],
            wait="600s",
        )

    plan.add_service(
        name="eez-proof-signer",
        config=ServiceConfig(
            image=eez.get("proof_signer_image", "eez-proof-signer:ci"),
            ports={
                "grpc": PortSpec(
                    number=SIGNER_PORT, transport_protocol="TCP", wait="2m"
                ),
            },
            files={"/out": deploy.files_artifacts[0]},
            env_vars={
                "EEZ_PROOF_SIGNER_KEY": signer_key,
                "RUST_LOG": eez.get("proof_signer_rust_log", "info"),
            },
            entrypoint=["/bin/sh", "-c"],
            cmd=[
                " ".join(
                    [
                        "set -eu; set -a; . /out/deployments.env; set +a;",
                        "exec eez-proof-signer",
                        "--listen-addr=0.0.0.0:{}".format(SIGNER_PORT),
                        "--chain-config=/out/l2-genesis.json",
                    ]
                )
            ],
        ),
    )

    plan.add_service(
        name="eez-follower",
        config=ServiceConfig(
            image=eez.get("eez_node_image", "eez-node:ci"),
            ports=dict(
                {
                    "l2-rpc": PortSpec(
                        number=FOLLOWER_RPC_PORT,
                        transport_protocol="TCP",
                        application_protocol="http",
                    ),
                },
                **peer_ports(eez, FOLLOWER_P2P_PORT)
            ),
            files={"/out": deploy.files_artifacts[0]},
            env_vars=node_env(
                eez,
                chain_id,
                {
                    "EEZ_L1_RPC_URL": l1.rpc_http_url,
                    "EEZ_L2_RPC_URL": "http://127.0.0.1:{}".format(FOLLOWER_RPC_PORT),
                },
            ),
            entrypoint=["/bin/sh", "-c"],
            cmd=[
                node_cmd(
                    "eez-follower",
                    FOLLOWER_RPC_PORT,
                    FOLLOWER_ENGINE_PORT,
                    FOLLOWER_P2P_PORT,
                )
            ],
        ),
    )

    if "composer_sequencer_address" in eez:
        add_composer(
            plan, eez, eth.all_participants, chain_id, deploy.files_artifacts[0]
        )
    if "sequencer_key" in eez:
        add_sequencer(
            plan, eez, eth.all_participants, chain_id, deploy.files_artifacts[0]
        )


def add_composer(plan, eez, participants, chain_id, deployments):
    """A reference composer, its blocks paying 0x…c001, and the Lighthouse that
    drives its embedded L1."""
    jwt = plan.run_sh(
        description="mint the JWT of the reference composer's embedded L1",
        image=eez.get("deploy_image", "eez-deploy:ci"),
        run="mkdir -p /jwt && openssl rand -hex 32 > /jwt/jwtsecret",
        store=[StoreSpec(src="/jwt/jwtsecret", name="eez-jwt")],
    ).files_artifacts[0]
    plan.add_service(
        name="eez-composer",
        config=ServiceConfig(
            image=eez.get("eez_node_image", "eez-node:ci"),
            # It opens some of them only once it has joined the sequencer, which
            # starts after the enclave.
            ports={
                name: PortSpec(number=number, transport_protocol="TCP", wait=None)
                for name, number in {
                    "l1-engine": EMBEDDED_L1_ENGINE_PORT,
                    "l2-rpc": L2_RPC_PORT,
                    "l1-xchain": L1_XCHAIN_PORT,
                    "l2-xchain": L2_XCHAIN_PORT,
                }.items()
            },
            files={"/out": deployments, "/genesis": "el_cl_genesis_data", "/jwt": jwt},
            env_vars=node_env(
                eez,
                chain_id,
                {
                    "EEZ_L1_CHAIN": "devnet",
                    "EEZ_L1_CHAIN_PATH": "/genesis/genesis.json",
                    "EEZ_L1_JWT_SECRET": "/jwt/jwtsecret",
                    "EEZ_L1_HTTP_PORT": str(EMBEDDED_L1_RPC_PORT),
                    "EEZ_L1_AUTH_PORT": str(EMBEDDED_L1_ENGINE_PORT),
                    "EEZ_L1_RPC_URL": "http://127.0.0.1:{}".format(
                        EMBEDDED_L1_RPC_PORT
                    ),
                    "EEZ_L1_TRUSTED_PEERS": participants[0].el_context.enode,
                    "EEZ_L2_RPC_URL": "http://127.0.0.1:{}".format(L2_RPC_PORT),
                    "EEZ_L1_XCHAIN_PORT": str(L1_XCHAIN_PORT),
                    "EEZ_L2_XCHAIN_PORT": str(L2_XCHAIN_PORT),
                    "EEZ_COMPOSER_NAME": "reference",
                    "EEZ_SEQUENCER_ADDRESS": eez["composer_sequencer_address"],
                },
            ),
            entrypoint=["/bin/sh", "-c"],
            cmd=[
                node_cmd(
                    "eez-composer",
                    L2_RPC_PORT,
                    L2_ENGINE_PORT,
                    L2_P2P_PORT,
                    # deployments.env names the sequencer's fee recipient.
                    HOST_ADDRESS
                    + " export EEZ_SEQUENCER_URL=http://$HOST:{} EEZ_L2_FEE_RECIPIENT=0x{}c001;".format(
                        eez["composer_sequencer_port"], "0" * 36
                    ),
                )
            ],
        ),
    )
    plan.add_service(
        name="eez-composer-lighthouse",
        config=ServiceConfig(
            image=eez.get("follower_image", "sigp/lighthouse:v8.1.2"),
            private_ip_address_placeholder="LIGHTHOUSE_IP",
            files={"/testnet": "el_cl_genesis_data", "/jwt": jwt},
            entrypoint=["lighthouse"],
            cmd=[
                "beacon_node",
                "--testnet-dir=/testnet",
                "--datadir=/data",
                "--execution-endpoint=http://eez-composer:{}".format(
                    EMBEDDED_L1_ENGINE_PORT
                ),
                "--jwt-secrets=/jwt/jwtsecret",
                "--boot-nodes=" + ",".join([p.cl_context.enr for p in participants]),
                "--libp2p-addresses="
                + ",".join([p.cl_context.multiaddr for p in participants]),
                "--trusted-peers="
                + ",".join([p.cl_context.peer_id for p in participants]),
                "--enable-private-discovery",
                "--disable-packet-filter",
                "--disable-enr-auto-update",
                "--enr-address=LIGHTHOUSE_IP",
                "--enr-udp-port=9000",
                "--enr-tcp-port=9000",
                "--subscribe-all-subnets",
                "--listen-address=0.0.0.0",
                "--port=9000",
            ],
        ),
    )


def add_sequencer(plan, eez, participants, chain_id, deployments):
    """A reference sequencer, posting through the enclave's builder."""
    builder = [
        p.el_context.dns_name
        for p in participants
        if "builder" in p.el_context.service_name
    ][0]
    l1 = participants[0].el_context
    plan.add_service(
        name="eez-sequencer",
        config=ServiceConfig(
            image=eez.get("eez_node_image", "eez-node:ci"),
            ports=dict(
                {
                    "l2-rpc": PortSpec(
                        number=L2_RPC_PORT,
                        transport_protocol="TCP",
                        application_protocol="http",
                        wait="5m",
                    ),
                    "compose": PortSpec(
                        number=COMPOSE_PORT, transport_protocol="TCP", wait="5m"
                    ),
                },
                **peer_ports(eez, L2_P2P_PORT, OVERLAY_PORT)
            ),
            files={"/out": deployments, "/genesis": "el_cl_genesis_data"},
            env_vars=node_env(
                eez,
                chain_id,
                dict(
                    {
                        "EEZ_L1_CHAIN": "devnet",
                        "EEZ_L1_CHAIN_PATH": "/genesis/genesis.json",
                        "EEZ_L1_RPC_URL": l1.rpc_http_url,
                        "EEZ_L1_TARGET_RPC_URL": l1.rpc_http_url,
                        "EEZ_L1_BUILDER_RPC_URL": "http://{}:{}".format(
                            builder, BUILDER_RPC_PORT
                        ),
                        "EEZ_L1_POSTER_KEY": eez["poster_key"],
                        "EEZ_PROVER_URL": "http://eez-proof-signer:{}".format(
                            SIGNER_PORT
                        ),
                        "EEZ_WITNESS_DB_PATH": "/data/witnesses",
                        "EEZ_MAX_SPECULATIVE_DEPTH": str(
                            eez.get("max_speculative_depth", 0)
                        ),
                        "EEZ_MAX_USER_TXS_PER_BUNDLE": str(
                            eez.get("max_user_txs_per_bundle", 3)
                        ),
                        "EEZ_COMPOSE_TIME_MS": str(eez.get("compose_time_ms", 1000)),
                        "EEZ_COMPOSE_LISTEN": "0.0.0.0:{}".format(COMPOSE_PORT),
                        "EEZ_SEQUENCER_KEY": eez["sequencer_key"],
                    },
                    **(
                        {"EEZ_P2P_LISTEN": "/ip4/0.0.0.0/tcp/{}".format(OVERLAY_PORT)}
                        if eez.get("peers", False)
                        else {}
                    )
                ),
            ),
            entrypoint=["/bin/sh", "-c"],
            cmd=[node_cmd("eez-sequencer", L2_RPC_PORT, L2_ENGINE_PORT, L2_P2P_PORT)],
        ),
    )


def peer_ports(eez, p2p_port, overlay_port=None):
    """With eez.peers, a node's devp2p port and its overlay port, if any; a
    node opens them only once it has launched."""
    if not eez.get("peers", False):
        return {}
    ports = {"p2p": PortSpec(number=p2p_port, transport_protocol="TCP", wait=None)}
    if overlay_port != None:
        ports["overlay"] = PortSpec(
            number=overlay_port, transport_protocol="TCP", wait=None
        )
    return ports


def node_env(eez, chain_id, extra):
    """The environment of a reference L2 node, with that of its role."""
    env = {
        "EEZ_L1_CHAIN_ID": chain_id,
        "EEZ_L1_BLOCK_TIME_MS": str(eez.get("l1_block_time_ms", 12000)),
        "EEZ_L2_BLOCK_TIME_MS": str(eez.get("l2_block_time_ms", 2000)),
        "EEZ_PROOF_TIME_MS": str(eez.get("proof_time_ms", 5000)),
        "EEZ_SUBMISSION_SLACK_MS": str(eez.get("submission_slack_ms", 500)),
        "EEZ_SYNC_L1_ONLY": "1",
        "EEZL2_ADDRESS": "0x4200000000000000000000000000000000000007",
        "RUST_LOG": "info",
    }
    env.update(extra)
    return env


def node_cmd(binary, rpc_port, engine_port, p2p_port, setup=""):
    """Runs a reference L2 node, after the shell statements of setup."""
    return " ".join(
        [
            "set -eu; set -a; . /out/deployments.env; set +a;",
            setup,
            "exec {} node".format(binary),
            "--chain=/out/l2-genesis.json",
            "--datadir=/data/l2",
            "--log.stdout.format=json",
            "--log.file.max-files=0",
            "--http --http.addr=0.0.0.0 --http.port={} --http.api=eth,net,web3,debug".format(
                rpc_port
            ),
            "--authrpc.addr=127.0.0.1 --authrpc.port={}".format(engine_port),
            "--port={0} --discovery.port={0} --discovery.v5.port={1}".format(
                p2p_port, p2p_port + 1
            ),
            "--ipcdisable --disable-discovery",
        ]
    )
