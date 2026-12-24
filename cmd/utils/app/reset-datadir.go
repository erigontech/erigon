package app

import (
	"context"
	"errors"
	"fmt"
	"os"

	g "github.com/anacrolix/generics"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/db/datadir/reset"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/chain"

	"github.com/erigontech/erigon/cmd/utils"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/snapcfg"
)

var (
	removeLocalFlag = cli.BoolFlag{
		Name:     "local",
		Usage:    "(DEPRECATED: use --keep-local-snapshots) --local=false keeps files not described in snapshot set. Chaindata is removed either way.",
		Value:    true,
		Aliases:  []string{"l"},
		Category: "Reset",
		Hidden:   true,
	}
	keepLocalSnapshotsFlag = cli.BoolFlag{
		Name:     "keep-local-snapshots",
		Usage:    "Keep snapshot files not described in snapshot set (probably generated locally). Chaindata is removed either way.",
		Value:    false,
		Category: "Reset",
	}
	allowMixedStateFlag = cli.BoolFlag{
		Name:     "allow-mixed-state",
		Usage:    "Proceed even when a step range would keep its commitment and accounts/storage files from different builds.",
		Value:    false,
		Category: "Reset",
	}
	resetCaplinFlag = cli.BoolFlag{
		Name:     "caplin",
		Usage:    "Also remove caplin/indexing, caplin/latest and caplin/history. Keep caplin/genesis-state. Blob sidecars and data columns stay unless you add --caplin-blobs.",
		Value:    false,
		Category: "Reset",
	}
	resetCaplinBlobsFlag = cli.BoolFlag{
		Name:     "caplin-blobs",
		Usage:    "Also remove caplin/blobs and caplin/column. Requires --caplin. Peers need not serve data older than the network's serving window.",
		Value:    false,
		Category: "Reset",
	}
	dryRunFlag = cli.BoolFlag{
		Name:     "dry-run",
		Usage:    "Print files that would be removed, but do not remove them.",
		Value:    false,
		Aliases:  []string{"n"},
		Category: "Reset",
	}
)

// Checks if a value was explicitly set in the given CLI command context or any of its parents. In
// urfave/cli@v2, you must check the lineage to see if a flag was set in any context. It may be
// different in v3.
func isSetLineage(cliCtx *cli.Command, flagName string) bool {
	for _, ctx := range cliCtx.Lineage() {
		if ctx.IsSet(flagName) {
			return true
		}
	}
	return false
}

func keepLocalSnapshots(cliCtx *cli.Command) (bool, error) {
	if !isSetLineage(cliCtx, removeLocalFlag.Name) {
		return cliCtx.Bool(keepLocalSnapshotsFlag.Name), nil
	}
	if isSetLineage(cliCtx, keepLocalSnapshotsFlag.Name) {
		return false, fmt.Errorf("--%s is deprecated, pass only --%s", removeLocalFlag.Name, keepLocalSnapshotsFlag.Name)
	}
	return !cliCtx.Bool(removeLocalFlag.Name), nil
}

func resetCliAction(ctx context.Context, cliCtx *cli.Command) (err error) {
	removeCaplin := cliCtx.Bool(resetCaplinFlag.Name)
	removeCaplinBlobs := cliCtx.Bool(resetCaplinBlobsFlag.Name)
	if removeCaplinBlobs && !removeCaplin {
		return errors.New("--caplin-blobs requires --caplin")
	}
	// This is set up in snapshots cli.Command.Before.
	logger := log.Root()
	keepLocal, err := keepLocalSnapshots(cliCtx)
	if err != nil {
		return err
	}
	if isSetLineage(cliCtx, removeLocalFlag.Name) {
		logger.Warn("--local is deprecated, use --keep-local-snapshots; chaindata is removed either way")
	}
	allowMixedState := cliCtx.Bool(allowMixedStateFlag.Name)
	dryRun := cliCtx.Bool(dryRunFlag.Name)
	dataDirPath := cliCtx.String(utils.DataDirFlag.Name)
	logger.Info("resetting datadir", "path", dataDirPath)

	dirs := datadir.Open(dataDirPath)

	configChainName, chainNameErr := getChainNameFromChainData(ctx, logger, dirs.Chaindata)

	chainName := cliCtx.String(utils.ChainFlag.Name)
	// Check the lineage, we don't want to use the mainnet default, but due to how urfave/cli@v2
	// works we shouldn't randomly re-add the chain flag in the current command context.
	if isSetLineage(cliCtx, utils.ChainFlag.Name) {
		if configChainName.Ok && configChainName.Value != chainName {
			// Pedantic but interesting.
			logger.Warn("chain name flag and chain config do not match", "flag", chainName, "config", configChainName.Value)
		}
		logger.Info("using chain name from flag", "chain", chainName)
	} else {
		if chainNameErr != nil {
			logger.Warn("error getting chain name from chaindata", "err", chainNameErr)
		}
		if !configChainName.Ok {
			return errors.New(
				"chain flag not set and chain name not found in chaindata. datadir is ready for sync, invalid, or requires chain flag to reset",
			)
		}
		chainName = configChainName.Unwrap()
		logger.Info("read chain name from config", "chain", chainName)
	}

	unlock, err := dirs.TryFlock()
	if err != nil {
		return fmt.Errorf("failed to lock data dir %v: %w", dirs.DataDir, err)
	}
	defer unlock()

	err = snapcfg.LoadPreverified(ctx, cliCtx.String(PreverifiedFlag.Name), &dirs, chainName, "")
	if err != nil {
		return
	}

	cfg, known := snapcfg.KnownCfg(chainName)
	if !known {
		// Wtf does this even imply?
		return fmt.Errorf("config for chain %v is not known", chainName)
	}
	// Should we check cfg.Local? We could be resetting to the preverified.toml...?
	logger.Info(
		"Loaded preverified snapshots hashes",
		"len", len(cfg.Preverified.Items),
		"chain", chainName,
	)

	if dryRun {
		log.Warn("Resetting datadir in dry run mode. Files that would be removed will be printed to stdout.")
	}

	// Here we intended to have a list of os.Root to restrict deletions. Instead, for now you should
	// do a dry run, and make sure to use good permissioning.
	//datadirOsRoot, err := os.OpenRoot(dirs.DataDir)
	//if err != nil {
	//	return fmt.Errorf("opening datadir: %w", err)
	//}

	r := reset.Reset{
		Dirs:                  &dirs,
		RemoveUnknown:         !keepLocal,
		AllowMixedStateBuilds: allowMixedState,
		RemoveCaplin:          removeCaplin,
		RemoveCaplinBlobs:     removeCaplinBlobs,
		Logger:                logger,
		PreverifiedSnapshots:  cfg.Preverified.Items,
		RemoveFunc: func(osName reset.OsFilePath) error {
			if dryRun {
				println(osName)
				return nil
			}
			logger.Debug("Removing datadir file", "name", osName)
			//return datadirOsRoot.Remove(string(osName))
			return dir.RemoveFile(string(osName))
		},
	}
	err = r.Run()
	if err != nil {
		return
	}
	if !dryRun {
		logger.Info("Reset complete. Start Erigon as usual, missing files will be downloaded.")
	}
	return
}

func getChainNameFromChainData(ctx context.Context, logger log.Logger, chainDataDir string) (_ g.Option[string], err error) {
	_, err = os.Stat(chainDataDir)
	if err != nil {
		return
	}
	var db kv.RoDB
	// Open with only the tables we actually need. Using the full ChaindataTablesCfg
	// would fail in Accede+Readonly mode if the database was created by an older version
	// that is missing tables added since then (e.g. GLOAS/ePBS tables added in v3.5.0).
	db, err = mdbx.New(dbcfg.ChainDB, logger).Path(chainDataDir).
		Accede(true).
		WithTableCfg(ChaindataSchemaForGenesis).
		Open(ctx)
	if err != nil {
		err = fmt.Errorf("opening chaindata database: %w", err)
		return
	}
	defer db.Close()
	var chainCfg *chain.Config
	// See tool.ChainConfigFromDB for another example, but that panics on errors.
	err = db.View(ctx, func(tx kv.Tx) (err error) {
		genesis, err := rawdb.ReadCanonicalHash(tx, 0)
		if err != nil {
			err = fmt.Errorf("reading genesis block hash: %w", err)
			return
		}
		// Do we need genesis block hash here?
		chainCfg, err = rawdb.ReadChainConfig(tx, genesis)
		if err != nil {
			err = fmt.Errorf("reading chain config: %w", err)
			return
		}
		return
	})
	if err != nil {
		err = fmt.Errorf("reading chaindata db: %w", err)
		return
	}
	if chainCfg == nil {
		return
	}
	return g.Some(chainCfg.ChainName), nil
}

func ChaindataSchemaForGenesis(_ kv.TableCfg) kv.TableCfg {
	return kv.TableCfg{
		kv.HeaderCanonical: {},
		kv.ConfigTable:     {},
	}
}
